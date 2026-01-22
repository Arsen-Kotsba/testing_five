"""
Задача 1: Анализ данных продаж
Анализ продаж с расчетом метрик, ABC-анализа и поиском проблемных товаров/категорий
"""

import pandas as pd
import numpy as np
from pathlib import Path
from typing import Tuple, Dict


def load_and_clean_data(file_path: str) -> pd.DataFrame:
    """
    Загружает данные из CSV и выполняет базовую очистку.
    
    Args:
        file_path: Путь к файлу sales_data.csv
        
    Returns:
        Очищенный DataFrame
    """
    print("Загрузка данных...")
    df = pd.read_csv(file_path)
    
    print(f"Исходное количество строк: {len(df)}")
    
    # Очистка данных
    # 1. Замена отрицательных количеств на 0
    quantity_columns = ['quantity_sold', 'quantity_purchased', 'losses']
    for col in quantity_columns:
        if col in df.columns:
            negative_count = (df[col] < 0).sum()
            if negative_count > 0:
                print(f"  Заменено отрицательных значений в {col}: {negative_count}")
                df[col] = df[col].clip(lower=0)
    
    # 2. Обработка NaN в ценах (заполнение медианой по категории)
    price_columns = ['purchase_price', 'selling_price']
    for col in price_columns:
        if col in df.columns:
            nan_count = df[col].isna().sum()
            if nan_count > 0:
                print(f"  Заполнение NaN в {col}: {nan_count} значений")
                df[col] = df.groupby('category')[col].transform(
                    lambda x: x.fillna(x.median())
                )
                # Если все еще есть NaN (например, если вся категория NaN), заполняем общим медианным значением
                df[col] = df[col].fillna(df[col].median())
    
    # 3. Обработка NaN в количествах (заполнение 0)
    for col in quantity_columns:
        if col in df.columns:
            nan_count = df[col].isna().sum()
            if nan_count > 0:
                print(f"  Заполнение NaN в {col}: {nan_count} значений нулями")
                df[col] = df[col].fillna(0)
    
    # 4. Удаление строк с NaN в критичных полях (product_id, category, date)
    critical_columns = ['product_id', 'category', 'date']
    initial_len = len(df)
    df = df.dropna(subset=critical_columns)
    removed = initial_len - len(df)
    if removed > 0:
        print(f"  Удалено строк с NaN в критичных полях: {removed}")
    
    # 5. Преобразование даты
    if 'date' in df.columns:
        df['date'] = pd.to_datetime(df['date'], errors='coerce')
        df = df.dropna(subset=['date'])
    
    print(f"Итоговое количество строк после очистки: {len(df)}")
    
    return df


def calculate_metrics(df: pd.DataFrame) -> pd.DataFrame:
    """
    Рассчитывает все требуемые метрики для каждого товара.
    
    Args:
        df: DataFrame с очищенными данными
        
    Returns:
        DataFrame с добавленными метриками
    """
    print("\nРасчет метрик...")
    
    df = df.copy()
    
    # Gross margin % = (selling_price - purchase_price) / selling_price × 100
    df['gross_margin_pct'] = np.where(
        df['selling_price'] > 0,
        ((df['selling_price'] - df['purchase_price']) / df['selling_price']) * 100,
        np.nan
    )
    
    # Markup % = (selling_price - purchase_price) / purchase_price × 100
    df['markup_pct'] = np.where(
        df['purchase_price'] > 0,
        ((df['selling_price'] - df['purchase_price']) / df['purchase_price']) * 100,
        np.nan
    )
    
    # Losses rate % = losses / quantity_purchased × 100
    df['losses_rate_pct'] = np.where(
        df['quantity_purchased'] > 0,
        (df['losses'] / df['quantity_purchased']) * 100,
        np.nan
    )
    
    # Inventory turnover = quantity_sold / ((quantity_purchased + losses) / 2)
    df['inventory_turnover'] = np.where(
        (df['quantity_purchased'] + df['losses']) > 0,
        df['quantity_sold'] / ((df['quantity_purchased'] + df['losses']) / 2),
        np.nan
    )
    
    # Выручка = quantity_sold × selling_price
    df['revenue'] = df['quantity_sold'] * df['selling_price']
    
    print("  Метрики рассчитаны")
    
    return df


def calculate_aggregated_metrics(df: pd.DataFrame) -> Tuple[pd.DataFrame, pd.DataFrame]:
    """
    Рассчитывает агрегированные метрики по товарам и категориям за весь период.
    
    Args:
        df: DataFrame с рассчитанными метриками
        
    Returns:
        Tuple из (DataFrame по товарам, DataFrame по категориям)
    """
    print("\nРасчет агрегированных метрик...")
    
    # Агрегация по товарам (за весь период)
    product_agg = df.groupby(['product_id', 'product_name', 'category']).agg({
        'revenue': 'sum',
        'quantity_sold': 'sum',
        'quantity_purchased': 'sum',
        'losses': 'sum',
        'purchase_price': 'mean',  # средняя цена покупки
        'selling_price': 'mean',   # средняя цена продажи
    }).reset_index()
    
    # Пересчет метрик на агрегированных данных
    product_agg['gross_margin_pct'] = np.where(
        product_agg['selling_price'] > 0,
        ((product_agg['selling_price'] - product_agg['purchase_price']) / product_agg['selling_price']) * 100,
        np.nan
    )
    
    product_agg['markup_pct'] = np.where(
        product_agg['purchase_price'] > 0,
        ((product_agg['selling_price'] - product_agg['purchase_price']) / product_agg['purchase_price']) * 100,
        np.nan
    )
    
    product_agg['losses_rate_pct'] = np.where(
        product_agg['quantity_purchased'] > 0,
        (product_agg['losses'] / product_agg['quantity_purchased']) * 100,
        np.nan
    )
    
    product_agg['inventory_turnover'] = np.where(
        (product_agg['quantity_purchased'] + product_agg['losses']) > 0,
        product_agg['quantity_sold'] / ((product_agg['quantity_purchased'] + product_agg['losses']) / 2),
        np.nan
    )
    
    # Агрегация по категориям
    category_agg = df.groupby('category').agg({
        'revenue': 'sum',
        'quantity_sold': 'sum',
        'quantity_purchased': 'sum',
        'losses': 'sum',
        'purchase_price': 'mean',
        'selling_price': 'mean',
    }).reset_index()
    
    # Пересчет метрик для категорий
    category_agg['gross_margin_pct'] = np.where(
        category_agg['selling_price'] > 0,
        ((category_agg['selling_price'] - category_agg['purchase_price']) / category_agg['selling_price']) * 100,
        np.nan
    )
    
    category_agg['markup_pct'] = np.where(
        category_agg['purchase_price'] > 0,
        ((category_agg['selling_price'] - category_agg['purchase_price']) / category_agg['purchase_price']) * 100,
        np.nan
    )
    
    category_agg['losses_rate_pct'] = np.where(
        category_agg['quantity_purchased'] > 0,
        (category_agg['losses'] / category_agg['quantity_purchased']) * 100,
        np.nan
    )
    
    category_agg['inventory_turnover'] = np.where(
        (category_agg['quantity_purchased'] + category_agg['losses']) > 0,
        category_agg['quantity_sold'] / ((category_agg['quantity_purchased'] + category_agg['losses']) / 2),
        np.nan
    )
    
    # Добавляем потери в рублях для категорий
    category_agg['losses_rub'] = category_agg['losses'] * category_agg['purchase_price']
    
    print(f"  Агрегировано товаров: {len(product_agg)}")
    print(f"  Агрегировано категорий: {len(category_agg)}")
    
    return product_agg, category_agg


def perform_abc_analysis(df: pd.DataFrame, revenue_col: str = 'revenue') -> pd.DataFrame:
    """
    Выполняет ABC-анализ по выручке.
    A — 80%, B — 15%, C — 5%
    
    Args:
        df: DataFrame с данными (по товарам или категориям)
        revenue_col: Название колонки с выручкой
        
    Returns:
        DataFrame с добавленной колонкой abc_class
    """
    print("\nВыполнение ABC-анализа...")
    
    df = df.copy()
    df = df.sort_values(revenue_col, ascending=False)
    
    # Кумулятивная доля выручки
    total_revenue = df[revenue_col].sum()
    df['cumulative_revenue'] = df[revenue_col].cumsum()
    df['cumulative_pct'] = (df['cumulative_revenue'] / total_revenue) * 100
    
    # Классификация
    df['abc_class'] = 'C'
    df.loc[df['cumulative_pct'] <= 80, 'abc_class'] = 'A'
    df.loc[(df['cumulative_pct'] > 80) & (df['cumulative_pct'] <= 95), 'abc_class'] = 'B'
    
    # Статистика
    abc_stats = df.groupby('abc_class').agg({
        revenue_col: ['count', 'sum', lambda x: (x.sum() / total_revenue) * 100]
    })
    print(f"  ABC-анализ завершен:")
    for cls in ['A', 'B', 'C']:
        count = (df['abc_class'] == cls).sum()
        revenue_pct = (df[df['abc_class'] == cls][revenue_col].sum() / total_revenue) * 100
        print(f"    Класс {cls}: {count} позиций, {revenue_pct:.2f}% выручки")
    
    return df


def find_top_categories_by_losses(category_agg: pd.DataFrame, top_n: int = 5) -> pd.DataFrame:
    """
    Находит топ-N категорий по потерям (в рублях и в %).
    
    Args:
        category_agg: DataFrame с агрегированными данными по категориям
        top_n: Количество топ категорий
        
    Returns:
        DataFrame с топ категориями
    """
    print(f"\nТоп-{top_n} категорий по потерям:")
    
    # По потерям в рублях
    top_by_rub = category_agg.nlargest(top_n, 'losses_rub')[
        ['category', 'losses_rub', 'losses_rate_pct']
    ].copy()
    top_by_rub = top_by_rub.sort_values('losses_rub', ascending=False)
    
    print("\n  По потерям в рублях:")
    for idx, row in top_by_rub.iterrows():
        print(f"    {row['category']}: {row['losses_rub']:,.2f} ₽ ({row['losses_rate_pct']:.2f}%)")
    
    # По потерям в процентах
    top_by_pct = category_agg.nlargest(top_n, 'losses_rate_pct')[
        ['category', 'losses_rub', 'losses_rate_pct']
    ].copy()
    top_by_pct = top_by_pct.sort_values('losses_rate_pct', ascending=False)
    
    print("\n  По потерям в процентах:")
    for idx, row in top_by_pct.iterrows():
        print(f"    {row['category']}: {row['losses_rate_pct']:.2f}% ({row['losses_rub']:,.2f} ₽)")
    
    return top_by_rub, top_by_pct


def find_problem_products(product_agg: pd.DataFrame, 
                         losses_rate_threshold: float = 8.0,
                         revenue_threshold: float = 500000) -> pd.DataFrame:
    """
    Находит товары с losses rate > threshold и выручкой > threshold.
    
    Args:
        product_agg: DataFrame с агрегированными данными по товарам
        losses_rate_threshold: Порог для losses rate (%)
        revenue_threshold: Порог для выручки (руб)
        
    Returns:
        DataFrame с проблемными товарами
    """
    print(f"\nТовары с losses rate > {losses_rate_threshold}% и выручкой > {revenue_threshold:,.0f} ₽:")
    
    problem_products = product_agg[
        (product_agg['losses_rate_pct'] > losses_rate_threshold) &
        (product_agg['revenue'] > revenue_threshold)
    ].copy()
    
    problem_products = problem_products.sort_values('losses_rate_pct', ascending=False)
    
    print(f"  Найдено товаров: {len(problem_products)}")
    if len(problem_products) > 0:
        print("\n  Детали:")
        for idx, row in problem_products.head(10).iterrows():
            print(f"    {row['product_name']} ({row['category']}): "
                  f"Losses rate: {row['losses_rate_pct']:.2f}%, "
                  f"Выручка: {row['revenue']:,.2f} ₽")
    
    return problem_products


def find_categories_low_turnover(category_agg: pd.DataFrame, 
                                 turnover_threshold: float = 1.5) -> pd.DataFrame:
    """
    Находит категории с turnover < threshold.
    
    Args:
        category_agg: DataFrame с агрегированными данными по категориям
        turnover_threshold: Порог для turnover
        
    Returns:
        DataFrame с категориями с низким turnover
    """
    print(f"\nКатегории с turnover < {turnover_threshold}:")
    
    low_turnover = category_agg[
        category_agg['inventory_turnover'] < turnover_threshold
    ].copy()
    
    low_turnover = low_turnover.sort_values('inventory_turnover')
    
    print(f"  Найдено категорий: {len(low_turnover)}")
    if len(low_turnover) > 0:
        print("\n  Детали:")
        for idx, row in low_turnover.iterrows():
            print(f"    {row['category']}: Turnover = {row['inventory_turnover']:.2f}, "
                  f"Выручка: {row['revenue']:,.2f} ₽")
    
    return low_turnover


def save_results(product_agg: pd.DataFrame, category_agg: pd.DataFrame,
                 product_abc: pd.DataFrame, category_abc: pd.DataFrame,
                 problem_products: pd.DataFrame, low_turnover: pd.DataFrame,
                 output_dir: str = 'results') -> None:
    """
    Сохраняет результаты анализа в Excel файлы.
    
    Args:
        product_agg: Агрегированные данные по товарам
        category_agg: Агрегированные данные по категориям
        product_abc: ABC-анализ по товарам
        category_abc: ABC-анализ по категориям
        problem_products: Проблемные товары
        low_turnover: Категории с низким turnover
        output_dir: Директория для сохранения результатов
    """
    print(f"\nСохранение результатов в директорию '{output_dir}'...")
    
    Path(output_dir).mkdir(exist_ok=True)
    
    # Сохранение в Excel с несколькими листами
    excel_path = Path(output_dir) / 'analysis_results.xlsx'
    with pd.ExcelWriter(excel_path, engine='openpyxl') as writer:
        product_abc.to_excel(writer, sheet_name='Товары_ABC', index=False)
        category_abc.to_excel(writer, sheet_name='Категории_ABC', index=False)
        problem_products.to_excel(writer, sheet_name='Проблемные_товары', index=False)
        low_turnover.to_excel(writer, sheet_name='Низкий_turnover', index=False)
    
    print(f"  Результаты сохранены в {excel_path}")


def main():
    """Основная функция для запуска анализа."""
    
    # Путь к файлу данных
    data_file = 'sales_data.csv'
    
    print("=" * 60)
    print("АНАЛИЗ ДАННЫХ ПРОДАЖ - ЗАДАЧА 1")
    print("=" * 60)
    
    # 1. Загрузка и очистка данных
    df = load_and_clean_data(data_file)
    
    # 2. Расчет метрик
    df = calculate_metrics(df)
    
    # 3. Агрегация по товарам и категориям
    product_agg, category_agg = calculate_aggregated_metrics(df)
    
    # 4. ABC-анализ
    product_abc = perform_abc_analysis(product_agg, revenue_col='revenue')
    category_abc = perform_abc_analysis(category_agg, revenue_col='revenue')
    
    # 5. Поиск топ-5 категорий по потерям
    top_by_rub, top_by_pct = find_top_categories_by_losses(category_agg, top_n=5)
    
    # 6. Поиск проблемных товаров
    problem_products = find_problem_products(product_agg, 
                                            losses_rate_threshold=8.0,
                                            revenue_threshold=500000)
    
    # 7. Поиск категорий с низким turnover
    low_turnover = find_categories_low_turnover(category_agg, turnover_threshold=1.5)
    
    # 8. Сохранение результатов
    save_results(product_agg, category_agg, product_abc, category_abc,
                 problem_products, low_turnover)
    
    print("\n" + "=" * 60)
    print("АНАЛИЗ ЗАВЕРШЕН")
    print("=" * 60)


if __name__ == '__main__':
    main()

