# Задача 1: Анализ данных продаж

## Описание

Скрипт выполняет комплексный анализ данных продаж:
- Загрузка и очистка данных
- Расчет метрик (Gross margin %, Markup %, Losses rate %, Inventory turnover, Revenue)
- ABC-анализ по выручке
- Поиск проблемных товаров и категорий

## Требования

- Python 3.7+
- pandas >= 1.5.0
- numpy >= 1.23.0
- openpyxl >= 3.0.0

## Установка зависимостей

```bash
pip install -r requirements.txt
```

или

```bash
pip install pandas numpy openpyxl
```

## Использование

1. Убедитесь, что файл `sales_data.csv` находится в той же директории, что и скрипт
2. Запустите скрипт:

```bash
python3 task1_analysis.py
```

## Результаты

Скрипт создаст:
- Директорию `results/` с файлом `analysis_results.xlsx`, содержащим:
  - **Товары_ABC** - ABC-анализ по товарам
  - **Категории_ABC** - ABC-анализ по категориям
  - **Проблемные_товары** - товары с losses rate > 8% и выручкой > 500,000 ₽
  - **Низкий_turnover** - категории с turnover < 1.5

## Выполняемые расчеты

### Метрики по товарам и категориям:
- **Gross margin %** = (selling_price - purchase_price) / selling_price × 100
- **Markup %** = (selling_price - purchase_price) / purchase_price × 100
- **Losses rate %** = losses / quantity_purchased × 100
- **Inventory turnover** = quantity_sold / ((quantity_purchased + losses) / 2)
- **Revenue** = quantity_sold × selling_price

### ABC-анализ:
- **Класс A**: 80% выручки
- **Класс B**: 15% выручки
- **Класс C**: 5% выручки

### Находимые результаты:
1. Топ-5 категорий по потерям (в рублях и в процентах)
2. Товары с losses rate > 8% и выручкой > 500,000 ₽
3. Категории с turnover < 1.5

## Очистка данных

Скрипт автоматически выполняет:
- Замену отрицательных количеств на 0
- Заполнение NaN в ценах медианой по категории
- Заполнение NaN в количествах нулями
- Удаление строк с NaN в критичных полях (product_id, category, date)

## Структура кода

Код организован в виде функций для переиспользования:
- `load_and_clean_data()` - загрузка и очистка
- `calculate_metrics()` - расчет метрик
- `calculate_aggregated_metrics()` - агрегация по товарам/категориям
- `perform_abc_analysis()` - ABC-анализ
- `find_top_categories_by_losses()` - топ категорий по потерям
- `find_problem_products()` - проблемные товары
- `find_categories_low_turnover()` - категории с низким turnover

Все функции можно использовать независимо для повторного анализа.

