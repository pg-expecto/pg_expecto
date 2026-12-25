# pg_expecto v12.2 — перечень функций PostgreSQL

Функции SQL-скрипта pg_expecto (система мониторинга производительности PostgreSQL), сгруппированные по модулям исходного файла. Описания взяты из заголовочных комментариев и `COMMENT ON FUNCTION` самого скрипта; у части функций комментарии-метаданные в исходнике содержат ошибки копипаста, в таких случаях использован заголовок секции.

Всего функций: **74**

## Состав модулей

- `background_processes_logs_functions.sql` — Журналы фоновых процессов (autovacuum): нет функций — события заполняются запросами модуля
- `core_cluster_functions.sql` — Статистика кластера и инциденты производительности: 2 функций
- `core_functions.sql` — Конфигурация pg_expecto: 5 функций
- `core_os_functions.sql` — Статистика ОС (vmstat, iostat): 2 функций
- `core_statement_functions.sql` — Статистика SQL-запросов: 4 функций
- `load_test_functions.sql` — Нагрузочное тестирование (pgbench): 33 функций
- `performance_metrics_for_markov_chain.sql` — Метрики производительности и цепь Маркова: 1 функций
- `report_*.sql` — Отчёты: 14 функций
- `stats_processing_functions.sql` — Корреляция, регрессия и комплексный анализ ожиданий (ВКО): 13 функций


## Статистика кластера и инциденты производительности (`core_cluster_functions.sql`)

- **cluster_stat_median**() — Текущие метрики оценки производительности
- **performance_metrics**() — Расчитать метрики оценки производительности

## Конфигурация pg_expecto (`core_functions.sql`)

- **default_configuration**() — Установить базовую конфигурацию
- **set_day_for_store**(`new_counter integer`) — Установить глубину хранения
- **is_markov_chain_enabled**() — Включен ли сбор данных для цепи Маркова
- **cleaning**() — Удалить старые данные из статистических таблиц
- **get_hour_before**(`finish_timestamp text`) — Получить текстовую строчку времени на час раньше

## Статистика ОС (vmstat, iostat) (`core_os_functions.sql`)

- **os_stat_vmstat**(`vmstat_string text`) — Сформировать статистику по метрикам vmstat
- **os_stat_iostat_device**(`iostat_string text`) — Сформировать статистику по метрикам iostat

## Статистика SQL-запросов (`core_statement_functions.sql`)

- **statement_stat**() — собрать исходные данные в таблицу statement_stat
- **statement_stat_median**(`start_timestamp text , finish_timestamp text`) — Агрегировать статистические данные за период
- **wait_event_jsonb**(`curr_dbid oid , curr_userid oid , curr_queryid bigint ,curr_wait_event_type text`) — Сформировать jsonb по ожиданиям SQL запроса для заданого типа ожиданий
- **wait_queryid_jsonb**(`curr_dbid oid , curr_userid oid , curr_queryid bigint`) — Сформировать jsonb по ожиданиям SQL запроса

## Нагрузочное тестирование (pgbench) (`load_test_functions.sql`)

- **load_test_new_test**() — Начать новый тест
- **load_test_set_testdb**(`new_testdb text`) — Установить имя тестовой БД
- **load_test_get_current_test_id**() — Получить id текущего теста
- **load_test_get_current_test_pass_id**() — Получить id тестового прохода
- **load_test_current_pass**() — Текущий проход
- **load_test_get_load**() — Текущее количество подключений для pgbench
- **load_test_set_load**() — Установить текущую нагрузку connections с учётом 3-часовой длительности и 10-минутных итераций
- **load_test_get_load_by_scenario**(`current_scenario integer`) — Текущее количество подключений для pgbench для заданного сценария
- **load_test_set_scenario_queryid**() — Установить quaryid для сценариев
- **load_test_get_start_timestamp**() — Получить время начала теста
- **load_test_get_finish_timestamp**() — Получить время окончания теста
- **load_test_set_start_load**(`new_start_load integer`) — Установить начальное количество подключений для pgbench
- **load_test_set_max_load**(`new_max_load integer`) — Установить максимальное количество подключений для pgbench
- **load_test_is_test_could_be_finished**() — Если тест может быть остановлен
- **load_test_start_collect_data**() — Начать собирать данные для статистики для текущей фазы теста
- **load_test_stop_collect_data**() — Завершить сбор данных для статистики для текущей фазы теста
- **load_test_has_the_first_hour_passed**() — ЕСЛИ идет первый час работы
- **load_test_increment_pass_counter**() — УВЕЛИЧИТЬ СЧЕТЧИК ИТЕРАЦИЙ
- **load_test_set_weight_for_scenario**(`current_scenario integer , new_weight real`) — УСТАНОВИТЬ ВЕС ДЛЯ ТЕСТОВОГО СЦЕНАРИЯ
- **save_dirty_background_ratio**(`new_dirty_background_ratio integer`) — ЗАФИКСИРОВАТЬ ПАРАМЕТРЫ vm
- **save_dirty_ratio**(`new_dirty_ratio integer`) — ЗАФИКСИРОВАТЬ ПАРАМЕТРЫ vm
- **save_dirty_background_bytes**(`new_dirty_background_bytes integer`) — ЗАФИКСИРОВАТЬ ПАРАМЕТРЫ vm
- **save_dirty_bytes**(`new_dirty_bytes integer`) — ЗАФИКСИРОВАТЬ ПАРАМЕТРЫ vm
- **save_dirty_expire_centisecs**(`new_dirty_expire_centisecs integer`) — ЗАФИКСИРОВАТЬ ПАРАМЕТРЫ vm
- **save_dirty_writeback_centisecs**(`new_dirty_writeback_centisecs integer`) — ЗАФИКСИРОВАТЬ ПАРАМЕТРЫ vm
- **save_vfs_cache_pressure**(`new_vfs_cache_pressure integer`) — ЗАФИКСИРОВАТЬ ПАРАМЕТРЫ vm
- **save_swappiness**(`new_swappiness integer`) — СОХРАНИТЬ ЗНАЧЕНИЕ ПАРАМЕТРА vm.swappiness
- **get_vm_params_list**() — получить список текущих параметров управления RAM
- **poisson_random**(`lambda double precision`) — Вспомогательная функция: генерация случайного числа по Пуассону с параметром lambda
- **load_test_poisson_session_count**(`period_hours integer, -- продолжительность основного теста (часы`) — Получить текущее количество сессий для pgbench удовлетворяющих пуассоновскому распределению.
- **load_test_poisson_set_period_hours**(`new_period_hours integer`) — Установить значение period_hours для пуассоновсконо распределения
- **load_test_poisson_set_average_load**(`new_average_load integer`) — Установить значение average_load для пуассоновсконо распределения
- **generate_incident_schedule**(`days_ahead INTEGER DEFAULT 7`) — Функция генерации расписания на заданное количество дней вперёд

## Метрики производительности и цепь Маркова (`performance_metrics_for_markov_chain.sql`)

- **get_current_os_waiting_correlation_for_markov_chain**() — получить текущее значение коэффициента корреляции для цепи маркова на окне 1 час

## Отчёты (`report_*.sql`)

- **report_queryid_stat**(`current_queryid bigint , current_wait_event_type text , start_timestamp text , finish_timestamp text`) — История выполения и ожиданий по отдельному SQL запросу
- **report_iostat**(`start_timestamp text , finish_timestamp text , device_name text`) — Данные для графиков по IOSTAT
- **report_load_test_loading**() — Отчет по нагрузочному тестированию
- **report_postgresql_cluster_performance**(`cluster_performance_start_timestamp text , cluster_performance_finish_timestamp text`) — Данные для построения графиков по производительности и ожиданиям СУБД
- **report_postgresql_wait_event_type**(`cluster_performance_start_timestamp text , cluster_performance_finish_timestamp text`) — КОРРЕЛЯЦИЯ ОЖИДАНИЙ СУБД и vmstat
- **report_queryid_for_pareto**(`start_timestamp text , finish_timestamp text , with_db BOOLEAN DEFAULT FALSE`) — Диаграмма Парето по queryid
- **report_shared_buffers**(`start_timestamp text , finish_timestamp text`) — Статистика shared_buffers
- **report_sql_list**(`start_timestamp text , finish_timestamp text`) — Список SQL выражений за период
- **report_vm_dirty**(`ram_all integer , start_timestamp text , finish_timestamp text`) — Статистика dirty_ratio/dirty_background_ratio
- **report_vmstat**(`start_timestamp text , finish_timestamp text`) — Данные для графиков по VMSTAT
- **report_vmstat_iostat**(`start_timestamp text , finish_timestamp text , device_name text`) — Корреляция метрик vmstat и iopstat
- **report_vmstat_performance**(`cluster_performance_start_timestamp text , cluster_performance_finish_timestamp text`) — .sql Статистика производительности vmstat
- **report_wait_event_type_for_pareto**(`start_timestamp text , finish_timestamp text`) — Диаграмма Парето по wait_event_type
- **report_wait_event_type_vmstat**(`cpu_count integer , ram_all integer , cluster_performance_start_timestamp text , cluster_performance_finish_timestamp text`) — .sql КОРРЕЛЯЦИЯ И ПРИЧИННОСТЬ ОЖИДАНИЙ СУБД и vmstat

## Корреляция, регрессия и комплексный анализ ожиданий (ВКО) (`stats_processing_functions.sql`)

- **quick_significance_check**() — БЫСТРАЯ ПРОВЕРКА ЗНАЧИМОСТИ КОРРЕЛЯЦИИ
- **student_t_cdf**(`t numeric, df INT`) — Вспомогательная функция student_t_cdf и реализация неполной бета-функции:
- **incomplete_beta**(`x numeric, a numeric, b numeric`) — RAISE EXCEPTION 'Степени свободы должны быть положительными';
- **log_gamma**(`z numeric`) — Модифицированная функция incomplete_beta
- **fill_corr_values_for_positive_corr**(`correlation_rec record`) — Заполнить значения корреляции для положительного коэффициента
- **fill_corr_values_for_negative_corr**(`correlation_rec record`) — Заполнить значения корреляции для отрицательного коэффициента
- **the_line_of_least_squares**() — ЛИНИЯ НАИМЕНЬШИХ КВАДРАТОВ для линии регрессии вида Y = a + bt
- **Y_X_regression_line**() — ЛИНИЯ НАИМЕНЬШИХ КВАДРАТОВ для линии регрессии вида Y = a + bX
- **interpretation_r2_coefficient**(`r_squared numeric`) — Интерпретация коэффициента детерминации
- **interpretation_K_coefficient**(`K_value DOUBLE PRECISION`) — Интерпретация коэффициента тренда
- **get_wce_activities**(`curr_wait_event_type text , curr_score_wait_event_type numeric`) — Заполнить данные по комплексному анализу ожижданий
- **fill_in_comprehensive_analysis_wait_event_type**(`title text , current_wait_type text , score_wait_event_type numeric , id_recomendations_need BOOLEAN DEFAULT TRUE`) — Заполнить данные по комплексному анализу ожиданий
- **fill_in_comprehensive_analysis_correlation**(`title text , current_wait_type text , vmstat_metric text , correlation_sign integer , reason_casulas_list text[]`) — Заполнить данные по комплексному анализу корреляции