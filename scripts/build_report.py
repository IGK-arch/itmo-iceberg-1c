"""Build the submission PDF from this run's Iceberg evidence and terminal captures."""
from xml.sax.saxutils import escape

from pdf_layout import ROOT, Report, TA_CENTER, TA_RIGHT, load, n

URL = 'https://github.com/IGK-arch/itmo-iceberg-1c'
ARCHIVE = 'https://raw.githubusercontent.com/IGK-arch/itmo-iceberg-1c/main/output/iceberg-silver-gold.zip'
SIZES = {1: 'Одиночные навыки', 2: 'Пары навыков', 3: 'Тройки навыков'}


def salary(value):
    if value is None:
        return '-'
    integer, _, fractional = f'{value:.2f}'.partition('.')
    return n(int(integer)) + (',' + fractional.rstrip('0') if int(fractional) else '')


def top_table(report, top, size):
    rows = [r for r in top if r['size'] == size]
    report.table(['№', 'Навыки', 'Вакансий', 'С зарплатой\nДЗ № 3 / hw3',
                  'Медиана\nДЗ № 3, ₽', 'Медиана\nhw3, ₽'], [
        [r['rank'], ' + '.join(r['skills']), n(r['vacancies']),
         f"{n(r['salary_vacancies'])} / {n(r['new_salary_vacancies'])}",
         salary(r['median_salary']), salary(r['median_at_30'])] for r in rows],
         [26, report.width-267, 63, 66, 57, 55], size=9.6)


def main():
    bronze = load('evidence/bronze.json')
    silver = load('evidence/silver.json')
    top = load('results/top30.json')
    equal = load('evidence/hw3-match.json')
    change = load('results/snapshot-comparison.json')
    tables = load('evidence/tables.json')
    counts = silver['salary_status']
    output = ROOT / 'output/pdf/Карташов_Игорь_J3312_Iceberg_PySpark.pdf'
    output.parent.mkdir(parents=True, exist_ok=True)
    r = Report(output)
    w = r.width

    r.page()
    r.p('Университет ИТМО','Body',16,20,5,TA_CENTER)
    r.p('Инженерия данных','Body',13,17,0,TA_CENTER)
    r.y -= 140
    r.p('ОТЧЁТ ПО ЛАБОРАТОРНОЙ РАБОТЕ № 6','Bold',18,23,13,TA_CENTER)
    r.p('Пакетная обработка больших данных','Bold',23,29,5,TA_CENTER)
    r.p('Apache Iceberg и PySpark','Body',16,22,12,TA_CENTER)
    r.p('Вариант 1. Программист, разработчик на 1С','Body',14,19,0,TA_CENTER)
    r.y -= 120
    r.p('Карташов Игорь Олегович','Body',14,18,3,TA_RIGHT)
    r.p('Группа J3312','Body',14,18,0,TA_RIGHT)
    r.y = 92
    r.p('Санкт-Петербург, 2026','Body',12,15,0,TA_CENTER)

    r.page('1. Загрузка исходных данных')
    r.p('Я взял тот же CSV с ИТ-вакансиями, что и в ДЗ № 3. Таблицы создал через PyIceberg 0.10.0, каталог разместил в локальном файле SQLite. Расчёты выполнял в PySpark 3.5.8 в режиме local[4] под Ubuntu в WSL2. Данные и метаданные Iceberg записал в локальный RustFS 1.0.3.')
    r.table(['Слой','Таблица Iceberg','Что в ней','Строк'], [
        ['Bronze', tables['bronze']['name'], 'Все поля CSV как строки', n(tables['bronze']['rows'])],
        ['Silver', tables['silver']['name'], 'Вакансии 1С, навыки и зарплата', n(tables['silver']['rows'])],
        ['Gold', tables['gold']['name'], 'Частоты и медианы стеков', n(tables['gold']['rows'])]],
        [61, 123, w-258, 74])
    r.p(f"CSV занимает {n(bronze['bytes'])} байта. Файл читал порциями по 8 000 записей через CSV-парсер, который учитывает кавычки и переносы строк в описаниях. Все {len(bronze['columns'])} поля сохранил строковыми, включая пустые значения. PyIceberg записал их в Parquet. После записи я пересчитал строки по снапшоту Bronze и сверил SHA-256 исходного файла с ДЗ № 3.")
    r.shot('layers','Рисунок 1. Число строк в Bronze, типы колонок и месячные партиции Silver.')
    r.p('PyIceberg читал нужные столбцы из снапшота и передавал их в Spark через временный Parquet. После расчёта Spark записывал результат во временные файлы, из которых PyIceberg собирал новый снапшот.')
    r.footer()

    r.page('2. Отбор и очистка')
    r.p('В Silver оставил роль «Программист, разработчик». В названии искал одновременно 1С (с русской или латинской буквой) и слова «программист», «разработчик», developer или programmer. Исключил названия с Битрикс, Bitrix и Java Developer. Совпадение состава отобранных вакансий с ДЗ № 3 проверил по SHA-256 списка ключей source:vacancy_id.')
    r.p('Даты привёл к DATE, границы зарплаты к DECIMAL, признак gross к BOOLEAN. Строку навыков разделил по точке с запятой, обрезал пробелы, привёл к нижнему регистру и убрал пустые элементы и повторы. Silver разбил по month(published_at). Месяцы проверил по метаданным после записи.')
    r.table(['Проверка','Что она ловит','Нарушений'], [
        ['Обязательные поля','Пустые ключ, название или роль.', n(silver['qa_missing_key'])],
        ['Дата публикации','Пустую, нераспознанную или будущую дату.', n(silver['qa_date'])],
        ['Дата снимка','Дату до публикации, пустую или будущую дату.', n(silver['qa_snapshot_date'])],
        ['Ключ вакансии','Повтор строки с тем же source и vacancy_id.', n(silver['qa_duplicate'])],
        ['Список навыков','Пустые элементы и дубли после очистки.', n(silver['qa_skills'])],
        ['Границы зарплаты','Нечисловые, неположительные и перепутанные границы.', n(silver['qa_bad_bounds'])],
        ['Зарплата на руки','Сумму вне диапазона от 10 000 до 2 000 000 ₽.', n(counts.get('outside_range',0))]],
        [113,w-189,76],size=10.4)
    r.shot('quality','Рисунок 2. Счётчики проверок и причины пропусков в зарплатах.')
    r.p(f"У {n(silver['qa_snapshot_date'])} вакансий дата снимка оказалась раньше публикации. Заменил дату снимка на NULL и сохранил флаг ошибки. Эти вакансии остались в Silver в партициях по дате публикации.",size=11,leading=14,gap=0)
    r.footer()

    r.page('3. Зарплата и расчёт стеков')
    r.p('Если работодатель указал обе границы зарплаты, брал их среднее. Если указал одну, брал её. USD, KZT и белорусские рубли перевёл по курсу Банка России на день публикации. Для белорусских рублей, которые в CSV обозначены BYR, взял курс BYN за тот же день.')
    r.p('Для gross=true считал 12 одинаковых месячных выплат. Годовой налог считал по ставке 13 % с первых 5 млн ₽ и 15 % с суммы сверх этого порога. Из месячной зарплаты вычитал одну двенадцатую годового налога. Зарплаты с gross=false уже указаны на руки.')
    r.p(f"В Silver сохранил {n(counts['ok'])} зарплаты, прошедшие проверки. Вакансии без пригодной зарплаты учитывал в частотах. У {n(silver['empty_skills'])} вакансий список навыков после очистки был пуст.")
    r.p('Перед расчётом распределил Silver по четырём партициям Spark. В каждой вакансии перебрал одиночные навыки, пары и тройки. Для каждой комбинации посчитал число вакансий, число пригодных зарплат и точную медиану. В первой версии медиана появлялась, если у стека было хотя бы 30 зарплат.')
    r.table(['Размер стека','Разных стеков','Вхождений в вакансии'], [
        [size, n(summary['stacks']), n(summary['occurrences'])] for size, summary in equal.items()],
        [112,164,w-276])
    r.shot('compare','Рисунок 3. Сверка трёх полных таблиц частот по SHA-256 и трёх топ-10 с ДЗ № 3.')
    r.p('Для сверки повторил старый расчёт зарплат. Взял только RUR с gross=false и обработал границы как в ДЗ № 3. У всех 30 позиций совпали число зарплат и медиана.')
    r.footer()

    r.page('4. Сверка с ДЗ № 3')
    r.p('Ранжировал по числу вакансий, при равенстве использовал алфавитный порядок навыков. Частоты совпали с ДЗ № 3, поэтому для них одна колонка. Зарплаты показаны отдельно для ДЗ № 3 и hw3, первой версии витрины с порогом 30.',size=11,leading=14)
    r.h(SIZES[1])
    top_table(r, top, 1)
    r.h(SIZES[2])
    top_table(r, top, 2)
    r.footer()

    r.page('4. Сверка с ДЗ № 3. Продолжение')
    r.h(SIZES[3])
    top_table(r, top, 3)
    diff = next(row for row in top if row['median_salary'] != row['median_at_30'] and row['median_at_30'] is not None)
    r.p(f"Например, для «{escape(' + '.join(diff['skills']))}» частота осталась {n(diff['vacancies'])}. В ДЗ № 3 медиана была {salary(diff['median_salary'])} ₽ по {n(diff['salary_vacancies'])} зарплатам. В новой витрине после пересчёта на руки и проверки диапазона учёл {n(diff['new_salary_vacancies'])} зарплаты. Медиана составила {salary(diff['median_at_30'])} ₽.")
    r.p('Медианы ДЗ № 3 взял из полной таблицы статистики. Порог в 20 зарплат тогда применялся к рейтингу зарплатных связок. В hw3 медиана в самой таблице появляется при 30 и более зарплатах.')
    r.footer()

    r.page('5. Две версии витрины')
    r.p('Первый снапшот Gold закрепил тегом hw3, затем перезаписал витрину с порогом 10. В истории перезапись видна как delete и append. Обе операции вошли в одну транзакцию. Старую версию прочитал по тегу hw3 и сравнил с текущей версией main.')
    r.shot('snapshots','Рисунок 4. История снапшотов Iceberg и результаты чтения hw3 и main.')
    groups = change['groups']
    totals = [sum(g[field] for g in groups) for field in ('stacks','with_median_hw3','with_median_now')]
    r.table(['Навыков','Стеков','С медианой hw3','С медианой main','Добавилось'], [
        [g['stack_size'], n(g['stacks']), n(g['with_median_hw3']), n(g['with_median_now']),
         n(g['with_median_now']-g['with_median_hw3'])] for g in groups] +
        [['Итого', *(n(total) for total in totals), n(totals[2]-totals[1])]],
        [57,83,115,119,w-374])
    r.p('Частоты, число зарплат в каждом стеке и уже рассчитанные медианы совпали. Новые медианы появились у стеков, для которых было от 10 до 29 зарплат.')
    r.table(['Пример стека','Зарплат','hw3, ₽','main, ₽'], [
        [' + '.join(row[f'skill_{i}'] for i in range(1,row['stack_size']+1)), n(row['salary_vacancies']),
         salary(row['hw3']), salary(row['current'])]
        for row in change['examples'] if row['rank']==1], [w-203,63,70,70], size=10.4)
    r.footer()

    r.page('6. Таблицы в RustFS')
    r.p('Выбрал RustFS, чтобы проверить, что Iceberg читает текущие и старые версии таблиц из S3. Для лабораторной поднял отдельный контейнер и создал бакет itmo-j3312-lakehouse. В SQLite остаются адреса метаданных. В бакете лежат Parquet, манифесты Avro и метаданные Iceberg в JSON.')
    r.p('При первом запуске Iceberg отклонил схему партиций Silver. После создания таблицы добавил month(published_at) по имени столбца. Для доступа к RustFS задал локальный S3 endpoint и адресацию бакета по пути. Запись проверил по списку объектов из ListObjectsV2.')
    r.shot('objects','Рисунок 5. Список объектов в бакете. Для каждого слоя видны Parquet, Avro и JSON.')
    r.p(f"По префиксу lab6 в бакете {n(sum(t['files'] for t in tables.values()))} объекта. В архив вошли каталог SQLite и {n(tables['silver']['files']+tables['gold']['files'])} объектов Silver и Gold. После восстановления в отдельном RustFS совпали число строк Silver, число партиций и число медиан в обеих версиях Gold.")
    r.p(f'<link href="{URL}" color="#185283">Репозиторий работы · github.com/IGK-arch/itmo-iceberg-1c</link> · '
        f'<link href="{ARCHIVE}" color="#185283">Архив Silver и Gold</link>','Sans',10.3,15,5)
    r.p('<link href="https://www.cbr.ru/development/SXML" color="#185283">Исторические курсы Банка России</link> · '
        '<link href="https://www.nalog.gov.ru/html/sites/www.rn24.nalog.ru/nvkk/07-2024.pdf#page=4" color="#185283">Ставки для расчёта НДФЛ</link>',
        'Sans',10.3,15,0)
    r.footer()
    assert r.y > 44
    r.c.save()
    print(output)


if __name__ == '__main__':
    main()
