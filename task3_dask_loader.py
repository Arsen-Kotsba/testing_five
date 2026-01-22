"""
Задача 3: Оптимизированная загрузка данных через Dask в MS SQL Server
Загрузка больших объемов данных из множественных CSV файлов с использованием Dask DataFrame

ЗАМЕЧЕННЫЕ ОСОБЕННОСТИ ПРИ РЕАЛИЗАЦИИ:

1. Российский формат чисел:
   - Функция normalize_numeric_column() обрабатывает различные варианты форматов:
     * "123,45" → 123.45 (запятая как десятичный разделитель)
     * "1 234,56" → 1234.56 (пробел как разделитель тысяч + запятая)
     * "1.234,56" → 1234.56 (точка как разделитель тысяч + запятая)
   - Если данные уже в формате с точкой, они обрабатываются как есть
   - Рекомендация: при наличии смешанных форматов в данных, предварительно нормализовать их

2. Производительность Dask:
   - Dask автоматически определяет оптимальный размер партиций
   - Для файлов < 100MB может создаваться 1 партиция (как в тестовом примере)
   - Для больших файлов рекомендуется явно указать blocksize в dd.read_csv()
   - При загрузке в БД данные вычисляются в память по партициям, что требует достаточного RAM

3. Обработка ошибок:
   - При ошибке чтения одного файла, обработка продолжается для остальных
   - Все ошибки логируются с подробной информацией
   - Функция не прерывается при частичных ошибках, что важно для больших объемов данных

4. Типы данных:
   - Автоматическое определение типов из первого файла
   - Если структура файлов различается, могут возникнуть проблемы
   - Рекомендация: убедиться в единообразии структуры всех CSV файлов

5. Загрузка в MS SQL Server:
   - Используется fast_executemany=True для ускорения вставки
   - Загрузка происходит по партициям для экономии памяти
   - Полная перезапись таблицы (if_exists='replace') - данные в таблице будут удалены
   - Рекомендация: сделать резервную копию перед загрузкой, если таблица содержит важные данные

6. Кодировка файлов:
   - По умолчанию используется UTF-8
   - Для файлов в других кодировках (например, cp1251) необходимо указать encoding
   - Рекомендация: проверить кодировку файлов перед загрузкой

7. ODBC драйвер:
   - Требуется установленный ODBC драйвер для SQL Server
   - На разных ОС используются разные способы установки
   - Рекомендация: проверить наличие драйвера перед запуском скрипта
"""

import os
import glob
from pathlib import Path
from typing import List, Optional
import logging

import dask.dataframe as dd
import pandas as pd
import numpy as np
from sqlalchemy import create_engine, text
from sqlalchemy.engine import Engine

# Настройка логирования
logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s - %(levelname)s - %(message)s'
)
logger = logging.getLogger(__name__)


def normalize_numeric_column(series: dd.Series, column_name: str) -> dd.Series:
    """
    Нормализует числовую колонку, обрабатывая российский формат чисел (запятая как разделитель).
    
    Args:
        series: Dask Series с данными
        column_name: Имя колонки (для логирования)
        
    Returns:
        Нормализованный Dask Series с числовыми значениями
    """
    def convert_value(x):
        """Конвертирует значение в число, обрабатывая запятую как десятичный разделитель."""
        if pd.isna(x):
            return np.nan
        
        # Если уже число, возвращаем как есть
        if isinstance(x, (int, float)):
            return float(x)
        
        # Преобразуем в строку и обрабатываем
        x_str = str(x).strip()
        
        # Удаляем пробелы (разделители тысяч)
        x_str = x_str.replace(' ', '')
        
        # Заменяем запятую на точку для российского формата
        if ',' in x_str and '.' not in x_str:
            x_str = x_str.replace(',', '.')
        # Если есть и запятая, и точка, запятая - разделитель тысяч
        elif ',' in x_str and '.' in x_str:
            # Определяем, что является десятичным разделителем
            # Если точка после запятой - запятая разделитель тысяч
            if x_str.rindex('.') > x_str.rindex(','):
                x_str = x_str.replace(',', '')
            else:
                x_str = x_str.replace('.', '').replace(',', '.')
        
        try:
            return float(x_str)
        except (ValueError, AttributeError):
            logger.warning(f"Не удалось преобразовать значение '{x}' в колонке '{column_name}' в число")
            return np.nan
    
    # Применяем конвертацию через map_partitions для эффективности
    return series.map(convert_value, meta=('value', 'float64'))


def load_csv_files_from_directory(
    directory_path: str,
    file_pattern: str = "*.csv",
    numeric_columns: Optional[List[str]] = None,
    categorical_columns: Optional[List[str]] = None,
    date_columns: Optional[List[str]] = None,
    encoding: str = 'utf-8',
    delimiter: str = ',',
    sample_size: int = 10000
) -> dd.DataFrame:
    """
    Загружает все CSV файлы из указанной директории в единый Dask DataFrame.
    
    Args:
        directory_path: Путь к директории с CSV файлами
        file_pattern: Паттерн для поиска файлов (по умолчанию "*.csv")
        numeric_columns: Список числовых колонок для нормализации российского формата
        categorical_columns: Список категориальных колонок
        date_columns: Список колонок с датами
        encoding: Кодировка файлов (по умолчанию 'utf-8')
        delimiter: Разделитель в CSV (по умолчанию ',')
        sample_size: Размер выборки для определения типов данных
        
    Returns:
        Объединенный Dask DataFrame
        
    Raises:
        ValueError: Если директория не существует или не найдено файлов
        Exception: При ошибках чтения файлов
    """
    directory_path = Path(directory_path)
    
    if not directory_path.exists():
        raise ValueError(f"Директория не существует: {directory_path}")
    
    if not directory_path.is_dir():
        raise ValueError(f"Указанный путь не является директорией: {directory_path}")
    
    # Поиск всех CSV файлов
    csv_files = list(directory_path.glob(file_pattern))
    
    if not csv_files:
        raise ValueError(f"Не найдено CSV файлов в директории {directory_path} с паттерном '{file_pattern}'")
    
    logger.info(f"Найдено {len(csv_files)} CSV файлов в директории {directory_path}")
    
    # Читаем первый файл для определения структуры
    first_file = csv_files[0]
    logger.info(f"Чтение структуры из файла: {first_file.name}")
    
    try:
        # Читаем небольшую выборку для определения типов
        sample_df = pd.read_csv(
            first_file,
            encoding=encoding,
            delimiter=delimiter,
            nrows=sample_size,
            low_memory=False
        )
        
        logger.info(f"Обнаружены колонки: {list(sample_df.columns)}")
        
        # Автоматическое определение числовых колонок, если не указаны
        if numeric_columns is None:
            numeric_columns = sample_df.select_dtypes(include=[np.number]).columns.tolist()
            # Также проверяем колонки, которые могут быть числовыми, но загружены как строки
            for col in sample_df.columns:
                if col not in numeric_columns and col not in (categorical_columns or []):
                    # Пробуем преобразовать несколько значений
                    try:
                        test_values = sample_df[col].dropna().head(10)
                        if len(test_values) > 0:
                            # Проверяем, можно ли преобразовать в число
                            test_conv = pd.to_numeric(test_values, errors='coerce')
                            if test_conv.notna().sum() / len(test_values) > 0.8:
                                numeric_columns.append(col)
                    except:
                        pass
        
        logger.info(f"Определены числовые колонки: {numeric_columns}")
        
        # Определение типов данных для Dask
        dtype_dict = {}
        for col in sample_df.columns:
            if col in (date_columns or []):
                dtype_dict[col] = 'object'  # Dask обработает даты позже
            elif col in (categorical_columns or []):
                dtype_dict[col] = 'object'
            elif col in numeric_columns:
                dtype_dict[col] = 'float64'
            else:
                dtype_dict[col] = 'object'
        
    except Exception as e:
        logger.error(f"Ошибка при чтении файла {first_file}: {str(e)}")
        raise Exception(f"Не удалось прочитать файл {first_file}: {str(e)}")
    
    # Загружаем все файлы через Dask
    dataframes = []
    successful_files = 0
    failed_files = []
    
    for csv_file in csv_files:
        try:
            logger.info(f"Загрузка файла: {csv_file.name}")
            
            # Читаем файл через Dask
            df = dd.read_csv(
                str(csv_file),
                encoding=encoding,
                delimiter=delimiter,
                dtype=dtype_dict,
                assume_missing=True,
                low_memory=False,
                blocksize=None  # Dask автоматически определит оптимальный размер блока
            )
            
            # Обработка российского формата чисел для числовых колонок
            if numeric_columns:
                for col in numeric_columns:
                    if col in df.columns:
                        # Проверяем, нужно ли конвертировать (если колонка уже числовая, пропускаем)
                        # Но для надежности конвертируем все числовые колонки
                        df[col] = normalize_numeric_column(df[col], col)
            
            # Преобразование дат
            if date_columns:
                for col in date_columns:
                    if col in df.columns:
                        df[col] = dd.to_datetime(df[col], errors='coerce', format='mixed')
            
            dataframes.append(df)
            successful_files += 1
            
        except Exception as e:
            error_msg = f"Ошибка при загрузке файла {csv_file.name}: {str(e)}"
            logger.error(error_msg)
            failed_files.append((csv_file.name, str(e)))
            # Продолжаем обработку остальных файлов
    
    if not dataframes:
        raise Exception("Не удалось загрузить ни один файл. Проверьте формат данных и кодировку.")
    
    if failed_files:
        logger.warning(f"Не удалось загрузить {len(failed_files)} файлов:")
        for file_name, error in failed_files:
            logger.warning(f"  - {file_name}: {error}")
    
    logger.info(f"Успешно загружено {successful_files} из {len(csv_files)} файлов")
    
    # Объединяем все DataFrame
    logger.info("Объединение данных...")
    combined_df = dd.concat(dataframes, ignore_index=True)
    
    # Вычисляем общее количество строк (может занять время для больших данных)
    logger.info("Подсчет общего количества строк...")
    total_rows = len(combined_df)
    logger.info(f"Общее количество строк в объединенном DataFrame: {total_rows:,}")
    
    return combined_df


def create_sql_server_engine(
    server: str,
    database: str,
    username: Optional[str] = None,
    password: Optional[str] = None,
    driver: str = "ODBC Driver 17 for SQL Server",
    trusted_connection: bool = False,
    port: int = 1433
) -> Engine:
    """
    Создает SQLAlchemy engine для подключения к MS SQL Server.
    
    Args:
        server: Имя сервера или адрес
        database: Имя базы данных
        username: Имя пользователя (если не используется trusted_connection)
        password: Пароль (если не используется trusted_connection)
        driver: ODBC драйвер для SQL Server
        trusted_connection: Использовать Windows аутентификацию
        port: Порт SQL Server (по умолчанию 1433)
        
    Returns:
        SQLAlchemy Engine объект
    """
    if trusted_connection:
        connection_string = (
            f"mssql+pyodbc://{server}:{port}/{database}?"
            f"driver={driver.replace(' ', '+')}&"
            f"trusted_connection=yes"
        )
    else:
        if not username or not password:
            raise ValueError("Необходимо указать username и password, либо использовать trusted_connection=True")
        connection_string = (
            f"mssql+pyodbc://{username}:{password}@{server}:{port}/{database}?"
            f"driver={driver.replace(' ', '+')}"
        )
    
    try:
        engine = create_engine(connection_string, fast_executemany=True)
        # Тестируем подключение
        with engine.connect() as conn:
            conn.execute(text("SELECT 1"))
        logger.info(f"Успешное подключение к MS SQL Server: {server}/{database}")
        return engine
    except Exception as e:
        logger.error(f"Ошибка подключения к MS SQL Server: {str(e)}")
        raise


def load_to_sql_server(
    dask_df: dd.DataFrame,
    engine: Engine,
    table_name: str,
    schema: Optional[str] = None,
    if_exists: str = 'replace',
    chunksize: int = 100000,
    index: bool = False
) -> None:
    """
    Загружает Dask DataFrame в MS SQL Server с полной перезаписью таблицы.
    
    Args:
        dask_df: Dask DataFrame для загрузки
        engine: SQLAlchemy Engine для подключения к БД
        table_name: Имя целевой таблицы
        schema: Имя схемы (опционально)
        if_exists: Действие при существовании таблицы ('replace', 'append', 'fail')
        chunksize: Размер чанка для загрузки
        index: Включать ли индекс в таблицу
    """
    logger.info(f"Начало загрузки данных в таблицу {schema + '.' if schema else ''}{table_name}")
    
    # Полное имя таблицы
    full_table_name = f"{schema}.{table_name}" if schema else table_name
    
    # Удаляем существующую таблицу, если требуется полная перезапись
    if if_exists == 'replace':
        try:
            with engine.connect() as conn:
                if schema:
                    # Проверяем существование схемы
                    conn.execute(text(f"IF NOT EXISTS (SELECT * FROM sys.schemas WHERE name = '{schema}') EXEC('CREATE SCHEMA {schema}')"))
                    conn.commit()
                
                # Удаляем таблицу, если существует
                drop_query = f"IF OBJECT_ID('{full_table_name}', 'U') IS NOT NULL DROP TABLE {full_table_name}"
                conn.execute(text(drop_query))
                conn.commit()
                logger.info(f"Существующая таблица {full_table_name} удалена")
        except Exception as e:
            logger.warning(f"Не удалось удалить существующую таблицу: {str(e)}")
    
    # Загружаем данные по частям (partitions)
    logger.info("Загрузка данных по частям...")
    
    total_partitions = dask_df.npartitions
    logger.info(f"Количество партиций для загрузки: {total_partitions}")
    
    first_chunk = True
    
    for i, partition in enumerate(dask_df.partitions):
        try:
            # Вычисляем партицию в память
            partition_df = partition.compute()
            
            if len(partition_df) == 0:
                continue
            
            # Загружаем в БД
            partition_df.to_sql(
                name=table_name,
                con=engine,
                schema=schema,
                if_exists='replace' if first_chunk else 'append',
                index=index,
                chunksize=chunksize,
                method='multi'  # Используем multi для быстрой вставки
            )
            
            first_chunk = False
            
            if (i + 1) % 10 == 0 or (i + 1) == total_partitions:
                logger.info(f"Загружено партиций: {i + 1}/{total_partitions}")
                
        except Exception as e:
            logger.error(f"Ошибка при загрузке партиции {i + 1}: {str(e)}")
            raise
    
    logger.info(f"Данные успешно загружены в таблицу {full_table_name}")
    
    # Проверяем количество загруженных строк
    try:
        with engine.connect() as conn:
            result = conn.execute(text(f"SELECT COUNT(*) FROM {full_table_name}"))
            row_count = result.scalar()
            logger.info(f"Количество строк в таблице: {row_count:,}")
    except Exception as e:
        logger.warning(f"Не удалось проверить количество строк: {str(e)}")


def process_and_load_to_sql(
    directory_path: str,
    sql_server: str,
    sql_database: str,
    sql_table: str,
    sql_schema: Optional[str] = None,
    sql_username: Optional[str] = None,
    sql_password: Optional[str] = None,
    sql_trusted_connection: bool = False,
    file_pattern: str = "*.csv",
    numeric_columns: Optional[List[str]] = None,
    categorical_columns: Optional[List[str]] = None,
    date_columns: Optional[List[str]] = None,
    encoding: str = 'utf-8'
) -> None:
    """
    Полный процесс: загрузка CSV файлов через Dask и загрузка в MS SQL Server.
    
    Args:
        directory_path: Путь к директории с CSV файлами
        sql_server: Имя сервера MS SQL Server
        sql_database: Имя базы данных
        sql_table: Имя целевой таблицы
        sql_schema: Имя схемы (опционально)
        sql_username: Имя пользователя БД
        sql_password: Пароль БД
        sql_trusted_connection: Использовать Windows аутентификацию
        file_pattern: Паттерн для поиска CSV файлов
        numeric_columns: Список числовых колонок
        categorical_columns: Список категориальных колонок
        date_columns: Список колонок с датами
        encoding: Кодировка CSV файлов
    """
    logger.info("=" * 60)
    logger.info("НАЧАЛО ПРОЦЕССА ЗАГРУЗКИ ДАННЫХ")
    logger.info("=" * 60)
    
    try:
        # Шаг 1: Загрузка данных через Dask
        logger.info("Шаг 1: Загрузка CSV файлов через Dask...")
        dask_df = load_csv_files_from_directory(
            directory_path=directory_path,
            file_pattern=file_pattern,
            numeric_columns=numeric_columns,
            categorical_columns=categorical_columns,
            date_columns=date_columns,
            encoding=encoding
        )
        
        # Шаг 2: Подключение к MS SQL Server
        logger.info("Шаг 2: Подключение к MS SQL Server...")
        engine = create_sql_server_engine(
            server=sql_server,
            database=sql_database,
            username=sql_username,
            password=sql_password,
            trusted_connection=sql_trusted_connection
        )
        
        # Шаг 3: Загрузка в БД
        logger.info("Шаг 3: Загрузка данных в MS SQL Server...")
        load_to_sql_server(
            dask_df=dask_df,
            engine=engine,
            table_name=sql_table,
            schema=sql_schema,
            if_exists='replace'
        )
        
        logger.info("=" * 60)
        logger.info("ПРОЦЕСС ЗАГРУЗКИ УСПЕШНО ЗАВЕРШЕН")
        logger.info("=" * 60)
        
    except Exception as e:
        logger.error(f"КРИТИЧЕСКАЯ ОШИБКА: {str(e)}")
        raise


def main():
    """
    Пример использования функции.
    Настройте параметры подключения к вашей БД перед запуском.
    """
    # Параметры подключения к MS SQL Server
    # ВАЖНО: Настройте эти параметры под вашу среду!
    SQL_SERVER = "localhost"  # или "server_name\\instance_name"
    SQL_DATABASE = "TestDB"
    SQL_TABLE = "sales_data"
    SQL_SCHEMA = "dbo"  # или None
    SQL_USERNAME = "sa"  # или None, если используется Windows аутентификация
    SQL_PASSWORD = "your_password"  # или None
    SQL_TRUSTED_CONNECTION = False  # True для Windows аутентификации
    
    # Путь к директории с CSV файлами
    CSV_DIRECTORY = "."  # Текущая директория, измените при необходимости
    
    # Определение колонок (можно определить автоматически, если не указано)
    NUMERIC_COLUMNS = [
        'purchase_price', 'selling_price', 
        'quantity_sold', 'quantity_purchased', 'losses', 
        'product_id', 'store_id'
    ]
    CATEGORICAL_COLUMNS = ['product_name', 'category']
    DATE_COLUMNS = ['date']
    
    # Запуск процесса
    process_and_load_to_sql(
        directory_path=CSV_DIRECTORY,
        sql_server=SQL_SERVER,
        sql_database=SQL_DATABASE,
        sql_table=SQL_TABLE,
        sql_schema=SQL_SCHEMA,
        sql_username=SQL_USERNAME,
        sql_password=SQL_PASSWORD,
        sql_trusted_connection=SQL_TRUSTED_CONNECTION,
        numeric_columns=NUMERIC_COLUMNS,
        categorical_columns=CATEGORICAL_COLUMNS,
        date_columns=DATE_COLUMNS
    )


if __name__ == '__main__':
    # Для тестирования без реального подключения к БД можно использовать только загрузку через Dask
    # Раскомментируйте следующую строку для тестирования загрузки данных:
    # dask_df = load_csv_files_from_directory(".", file_pattern="*.csv")
    # print(f"Загружено строк: {len(dask_df)}")
    
    # Для полного процесса раскомментируйте:
    # main()
    
    print("Для использования настройте параметры подключения в функции main()")
    print("Или используйте функцию process_and_load_to_sql() напрямую с вашими параметрами")

