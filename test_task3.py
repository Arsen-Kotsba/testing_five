"""
Тестовый скрипт для демонстрации функциональности Задачи 3
Тестирует загрузку данных через Dask без подключения к БД
"""

from task3_dask_loader import load_csv_files_from_directory
import dask.dataframe as dd

def test_load_data():
    """Тестирует загрузку данных через Dask."""
    
    print("=" * 60)
    print("ТЕСТ ЗАГРУЗКИ ДАННЫХ ЧЕРЕЗ DASK")
    print("=" * 60)
    
    # Загрузка данных
    dask_df = load_csv_files_from_directory(
        directory_path=".",
        file_pattern="sales_data.csv",
        numeric_columns=[
            'purchase_price', 'selling_price', 
            'quantity_sold', 'quantity_purchased', 'losses',
            'product_id', 'store_id'
        ],
        categorical_columns=['product_name', 'category'],
        date_columns=['date']
    )
    
    print(f"\nЗагружено строк: {len(dask_df):,}")
    print(f"Количество партиций: {dask_df.npartitions}")
    print(f"Колонки: {list(dask_df.columns)}")
    
    # Пример работы с данными
    print("\n" + "=" * 60)
    print("ПРИМЕРЫ РАБОТЫ С ДАННЫМИ")
    print("=" * 60)
    
    # Вычисляем выручку
    dask_df = dask_df.copy()
    dask_df['revenue'] = dask_df['quantity_sold'] * dask_df['selling_price']
    
    # Агрегация по категориям
    print("\nАгрегация по категориям (первые 5 строк):")
    category_summary = dask_df.groupby('category').agg({
        'revenue': 'sum',
        'quantity_sold': 'sum',
        'quantity_purchased': 'sum'
    }).compute()
    
    print(category_summary.head())
    
    # Статистика по числовым колонкам
    print("\nСтатистика по числовым колонкам:")
    numeric_stats = dask_df[['purchase_price', 'selling_price', 'quantity_sold']].describe().compute()
    print(numeric_stats)
    
    print("\n" + "=" * 60)
    print("ТЕСТ ЗАВЕРШЕН УСПЕШНО")
    print("=" * 60)

if __name__ == '__main__':
    test_load_data()

