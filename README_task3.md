# Задача 3: Оптимизированная загрузка данных через Dask в MS SQL Server

## Описание

Скрипт для эффективной загрузки больших объемов данных (десятки миллионов строк) из множественных CSV файлов в MS SQL Server с использованием Dask DataFrame.

## Особенности

- ✅ Загрузка всех CSV файлов из директории через Dask DataFrame
- ✅ Обработка российского формата чисел (запятая как десятичный разделитель)
- ✅ Автоматическое определение типов данных
- ✅ Обработка ошибок при чтении файлов
- ✅ Загрузка в MS SQL Server с полной перезаписью таблицы
- ✅ Эффективная обработка больших объемов данных

## Требования

- Python 3.7+
- pandas >= 1.5.0
- numpy >= 1.23.0
- dask >= 2023.1.0
- sqlalchemy >= 2.0.0
- pyodbc >= 4.0.0
- MS SQL Server с установленным ODBC драйвером

## Установка зависимостей

```bash
pip install -r requirements.txt
```

### Установка ODBC драйвера для MS SQL Server

**Windows:**
- Обычно уже установлен или доступен через Microsoft

**macOS:**
```bash
brew tap microsoft/mssql-release https://github.com/Microsoft/homebrew-mssql-release
brew update
brew install msodbcsql17
```

**Linux (Ubuntu/Debian):**
```bash
curl https://packages.microsoft.com/keys/microsoft.asc | sudo apt-key add -
curl https://packages.microsoft.com/config/ubuntu/20.04/prod.list | sudo tee /etc/apt/sources.list.d/mssql-release.list
sudo apt-get update
sudo apt-get install msodbcsql17
```

## Использование

### Базовое использование

```python
from task3_dask_loader import process_and_load_to_sql

process_and_load_to_sql(
    directory_path="./data",  # Путь к директории с CSV файлами
    sql_server="localhost",
    sql_database="TestDB",
    sql_table="sales_data",
    sql_schema="dbo",
    sql_username="sa",
    sql_password="your_password",
    sql_trusted_connection=False,
    numeric_columns=['purchase_price', 'selling_price', 'quantity_sold'],
    categorical_columns=['product_name', 'category'],
    date_columns=['date']
)
```

### Использование Windows аутентификации

```python
process_and_load_to_sql(
    directory_path="./data",
    sql_server="localhost",
    sql_database="TestDB",
    sql_table="sales_data",
    sql_trusted_connection=True  # Использует Windows аутентификацию
)
```

### Только загрузка данных через Dask (без БД)

```python
from task3_dask_loader import load_csv_files_from_directory
import dask.dataframe as dd

# Загрузка данных
dask_df = load_csv_files_from_directory(
    directory_path="./data",
    file_pattern="*.csv",
    numeric_columns=['purchase_price', 'selling_price'],
    date_columns=['date']
)

# Работа с данными
print(f"Количество строк: {len(dask_df)}")
print(f"Количество партиций: {dask_df.npartitions}")

# Вычисление (lazy evaluation)
result = dask_df.groupby('category')['revenue'].sum().compute()
print(result)
```

## Параметры функций

### `load_csv_files_from_directory()`

- `directory_path` - Путь к директории с CSV файлами
- `file_pattern` - Паттерн поиска файлов (по умолчанию "*.csv")
- `numeric_columns` - Список числовых колонок (автоопределение, если None)
- `categorical_columns` - Список категориальных колонок
- `date_columns` - Список колонок с датами
- `encoding` - Кодировка файлов (по умолчанию 'utf-8')
- `delimiter` - Разделитель в CSV (по умолчанию ',')
- `sample_size` - Размер выборки для определения типов (по умолчанию 10000)

### `process_and_load_to_sql()`

- `directory_path` - Путь к директории с CSV файлами
- `sql_server` - Имя сервера MS SQL Server
- `sql_database` - Имя базы данных
- `sql_table` - Имя целевой таблицы
- `sql_schema` - Имя схемы (опционально, по умолчанию None)
- `sql_username` - Имя пользователя БД
- `sql_password` - Пароль БД
- `sql_trusted_connection` - Использовать Windows аутентификацию
- `file_pattern` - Паттерн для поиска CSV файлов
- `numeric_columns` - Список числовых колонок
- `categorical_columns` - Список категориальных колонок
- `date_columns` - Список колонок с датами
- `encoding` - Кодировка CSV файлов

## Обработка российского формата чисел

Скрипт автоматически обрабатывает числа в российском формате:
- Запятая как десятичный разделитель: `123,45` → `123.45`
- Пробелы как разделители тысяч: `1 234,56` → `1234.56`
- Смешанные форматы обрабатываются корректно

## Обработка ошибок

Скрипт включает обработку следующих ошибок:
- Отсутствие директории или файлов
- Ошибки чтения отдельных файлов (продолжает обработку остальных)
- Ошибки подключения к БД
- Ошибки загрузки данных в БД
- Проблемы с типами данных

Все ошибки логируются с подробной информацией.

## Производительность

Dask обрабатывает данные по частям (partitions), что позволяет:
- Работать с данными, превышающими объем RAM
- Параллельно обрабатывать файлы
- Эффективно использовать ресурсы системы

Рекомендации:
- Используйте SSD для хранения данных
- Увеличьте количество партиций для больших файлов
- Настройте размер чанков при загрузке в БД

## Примеры использования

### Пример 1: Загрузка данных из текущей директории

```python
from task3_dask_loader import process_and_load_to_sql

process_and_load_to_sql(
    directory_path=".",
    sql_server="localhost",
    sql_database="SalesDB",
    sql_table="sales_data",
    sql_trusted_connection=True
)
```

### Пример 2: Загрузка с указанием колонок

```python
process_and_load_to_sql(
    directory_path="./csv_files",
    sql_server="server_name",
    sql_database="TestDB",
    sql_table="products",
    sql_schema="sales",
    sql_username="user",
    sql_password="pass",
    numeric_columns=['price', 'quantity', 'id'],
    categorical_columns=['name', 'category'],
    date_columns=['created_date', 'updated_date']
)
```

### Пример 3: Работа с данными в памяти

```python
from task3_dask_loader import load_csv_files_from_directory

# Загрузка
dask_df = load_csv_files_from_directory("./data")

# Фильтрация
filtered = dask_df[dask_df['revenue'] > 1000000]

# Агрегация
summary = filtered.groupby('category').agg({
    'revenue': 'sum',
    'quantity_sold': 'sum'
}).compute()

print(summary)
```

## Логирование

Скрипт использует стандартный модуль logging Python. Все операции логируются с уровнем INFO и выше.

Для изменения уровня логирования:

```python
import logging
logging.basicConfig(level=logging.DEBUG)
```

## Примечания

1. **Полная перезапись таблицы**: По умолчанию таблица полностью перезаписывается (`if_exists='replace'`). Убедитесь, что это соответствует вашим требованиям.

2. **Типы данных**: Dask автоматически определяет типы данных из первого файла. Убедитесь, что все файлы имеют одинаковую структуру.

3. **Память**: Dask обрабатывает данные по частям, но при загрузке в БД данные вычисляются в память. Убедитесь, что у вас достаточно RAM для загрузки партиций.

4. **Кодировка**: Если файлы используют другую кодировку (например, cp1251), укажите это в параметре `encoding`.

## Устранение неполадок

### Ошибка подключения к БД
- Проверьте правильность параметров подключения
- Убедитесь, что ODBC драйвер установлен
- Проверьте доступность сервера и базы данных

### Ошибки чтения файлов
- Проверьте кодировку файлов
- Убедитесь, что все файлы имеют одинаковую структуру
- Проверьте наличие специальных символов в данных

### Проблемы с производительностью
- Увеличьте размер партиций Dask
- Используйте более мощное оборудование
- Рассмотрите возможность загрузки данных по частям

