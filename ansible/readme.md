# Ansible-роль `pg_expecto`

Роль для автоматической установки системы мониторинга производительности
PostgreSQL **pg_expecto** (репозиторий [pg-expecto/pg_expecto](https://github.com/pg-expecto/pg_expecto))
на хосты с PostgreSQL 12+.

Роль берёт на себя полный контур развёртывания:

- установку системных пакетов (`git`, `zip`, `sysstat`, `gawk`);
- предварительные проверки окружения (утилиты, версия PostgreSQL, расширения);
- настройку конфигурации PostgreSQL через `ALTER SYSTEM`
  (логирование, `track_io_timing`, `password_encryption`, `shared_preload_libraries`);
- настройку `pg_hba.conf` для аутентификации роли `expecto_user` по `scram-sha-256`;
- запуск штатного инсталлятора `pg_expecto_install.sh` (создание `expecto_db`,
  расширений, схемы репозитория, служебных скриптов);
- безопасную доставку пароля роли `expecto_user` (через Ansible Vault-переменную,
  в AWX — через credential; пароль не попадает ни в код, ни в логи);
- синхронизацию `~postgres/.pgpass` для беспарольной работы cron-заданий;
- настройку cron: сборщик статистики ежеминутно, нагрузочный тест ежедневно.

Роль идемпотентна: повторный запуск без `pg_expecto_reinstall: true` не меняет
состояние и не трогает накопленные данные.

## Структура роли

```
ansible/
└── roles/pg_expecto/
    ├── defaults/main.yml      # все переменные роли (с пояснениями)
    ├── tasks/main.yml         # основная последовательность тасков
    ├── tasks/prechecks.yml    # предварительные проверки окружения
    ├── tasks/postgresql.yml   # конфигурация PostgreSQL и pg_hba
    ├── handlers/main.yml      # reload / restart postgresql
    └── templates/pgpass.j2    # шаблон .pgpass
```

---

## Требования

| Компонент | Требование |
|---|---|
| PostgreSQL | версия 12+, кластер уже установлен и запущен |
| Расширения | `pg_stat_statements`, `pg_wait_sampling` — установлены как пакеты (contrib), роль проверит их доступность |
| ОС | Debian/Ubuntu (пакеты ставятся через `ansible.builtin.package`) |
| Ansible | 2.10+, коллекция `community.postgresql` |
| Доступ | sudo/root на целевых хостах, ssh-доступ с управляющей машины |

> Важная зависимость: скрипты `pg_expecto` в блоке vmstat используют функцию
> `asort`, которая есть только в **GNU awk**. Роль ставит пакет `gawk`;
> на Debian при его установке `awk` по умолчанию переключается на gawk автоматически.

---

## Переменные роли

Основные переменные (полный список с комментариями — в `defaults/main.yml`):

| Переменная | По умолчанию | Назначение |
|---|---|---|
| `pg_expecto_repo_url` | `https://github.com/pg-expecto/pg_expecto.git` | источник инсталлятора |
| `pg_expecto_repo_version` | `main` | ветка/тег исходников |
| `pg_expecto_install_dir` | `/postgres/pg_expecto` | каталог установки |
| `pg_expecto_reports_dir` | `/tmp/pg_expecto_reports` | каталог отчётов |
| `pg_expecto_log_dir` | `/log/pg_log` | `log_directory` PostgreSQL |
| `pg_expecto_os_packages` | git, zip, sysstat, gawk | системные пакеты |
| `pg_expecto_db` | `expecto_db` | основная БД репозитория |
| `pg_expecto_test_db` | `pgbench_db` | БД нагрузочного теста (создаёт `load_test.sh`) |
| `pg_expecto_role` | `expecto_user` | роль для подключения к репозиторию |
| `pg_expecto_password` | см. ниже | пароль `expecto_user` |
| `vault_pg_expecto_password` | `ChangeAfterInstall` | источник реального пароля (vault / AWX credential) |
| `pg_expecto_hba_method` | `scram-sha-256` | метод аутентификации |
| `pg_expecto_manage_pgconf` | `true` | управлять конфигурацией через `ALTER SYSTEM` |
| `pg_expecto_manage_cron` | `true` | управлять cron-заданиями |
| `pg_expecto_reinstall` | `false` | **осторожно**: принудительная переустановка (см. ниже) |

### Пароль

Пароль `expecto_user` передаётся через переменную `vault_pg_expecto_password`.
В `defaults/main.yml` сделана связка:

```yaml
pg_expecto_password: "{{ vault_pg_expecto_password | default('ChangeAfterInstall') }}"
```

- Реальный пароль не хранится в коде: он приходит из зашифрованной переменной
  (`ansible-vault`) или из AWX credential.
- Если пароль не задан, роль пропускает смену пароля (маркер-заглушка
  `ChangeAfterInstall` распознаётся условием `!= 'ChangeAfterInstall'`).

### `pg_expecto_reinstall` — деструктивный флаг

При `true` роль удаляет каталоги `sh/` и `sql/` и запускает инсталлятор,
который **пересоздаёт `expecto_db` и `pgbench_db`** — накопленная статистика
теряется. Используйте только для первичной установки или осознанной
переустановки. По умолчанию `false`: инсталлятор запускается только если
`expecto_db` отсутствует.

---

## Сценарий 1. Установка через AWX

### Шаг 1. Проект

**Resources → Projects → Add**:

- SCM URL: `https://github.com/pg-expecto/pg_expecto.git`
- Branch: `main`
- Область обновления: `Update Revision on Launch` (или Sync вручную перед запуском)

Выполните Sync и убедитесь, что карточка проекта показывает актуальный
SCM Revision.

### Шаг 2. Credential Type

**Administration → Credential Types → Add**.

> В старых версиях AWX в Input configuration допустимы только типы
> `string` и `boolean` — `Secret` может не пройти валидацию. Это не влияет
> на безопасность: AWX шифрует значения после сохранения.

**Input configuration:**

```yaml
fields:
  - id: vault_pg_expecto_password
    type: string
    label: vault_pg_expecto_password
```

**Injector configuration:**

```yaml
extra_vars:
  vault_pg_expecto_password: "{{ vault_pg_expecto_password }}"
```

### Шаг 3. Credential

**Resources → Credentials → Add**:

- Name: `pg_expecto_db_password`
- Credential Type: `PostgreSQL password (pg_expecto)`
- Organization: та же, что у шаблона
- Поле `vault_pg_expecto_password`: реальный пароль

После сохранения значение отображается как `$encrypted$`.

### Шаг 4. Шаблон задания

**Templates → Add → Job Template**:

- Playbook: `ansible/playbook.yml` (см. сценарий 2 — тот же плейбук)
- Credentials: привяжите `pg_expecto_db_password` (и credential для ssh-доступа к хостам)
- Variables (YAML):

```yaml
pg_expecto_reinstall: false
```

> Не задавайте в Variables `vault_pg_expecto_password` — его должен
> поставлять только credential. Заглушка в Variables перебьёт credential
> из-за приоритета extra vars, и смена пароля будет пропущена.

### Шаг 5. Запуск

- При первичной установке: в Variables укажите `pg_expecto_reinstall: true`,
  запустите шаблон, после успешного прогона верните `false`.
- Повторный запуск не требует каких-либо изменений.

---

## Сценарий 2. Установка через чистый Ansible

### Шаг 1. Инвентарь

```ini
# inventory.ini
[pg_expecto_hosts]
psql1 ansible_host=10.0.0.11
psql2 ansible_host=10.0.0.12

[pg_expecto_hosts:vars]
ansible_user=test
ansible_become=true
```

### Шаг 2. Пароль

Вариант А — vault-файл:

```bash
ansible-vault create group_vars/pg_expecto_hosts/vault.yml
```

```yaml
vault_pg_expecto_password: "<реальный пароль>"
```

Вариант Б — через `--extra-vars` при запуске (только для разового прогона,
не сохраняйте в истории shell).

### Шаг 3. Playbook

```yaml
# playbook.yml
---
- name: Установка pg_expecto
  hosts: pg_expecto_hosts
  become: true
  collections:
    - community.postgresql
  roles:
    - ansible/roles/pg_expecto
```

### Шаг 4. Запуск

Первичная установка:

```bash
ansible-playbook -i inventory.ini playbook.yml \
  -e "pg_expecto_reinstall=true" \
  --ask-vault-pass
```

Все последующие прогоны — без `-e` (идемпотентно, данные сохраняются):

```bash
ansible-playbook -i inventory.ini playbook.yml --ask-vault-pass
```

---

## Контрольный список проверок после установки

Выполняется на целевом хосте (под `postgres`):

```bash
# 1. Создана база репозитория (pgbench_db появится после первого load_test)
sudo -u postgres psql -tAc "SELECT datname FROM pg_database"
# ожидание: expecto_db в списке

# 2. Пароль expecto_user хранится в SCRAM, а не в MD5
sudo -u postgres psql -tAc \
  "SELECT rolpassword LIKE 'SCRAM%' FROM pg_authid WHERE rolname='expecto_user'"
# ожидание: t

# 3. Подключение expecto_user без интерактивного пароля (.pgpass + pg_hba)
sudo -u postgres psql -U expecto_user -d expecto_db -tAc "SELECT current_user"
# ожидание: expecto_user, без запроса пароля

# 4. Лог инсталлятора завершён штатно
tail -n 30 /postgres/pg_expecto/pg_expecto_install.log
# ожидание: «ИНСТАЛЛЯЦИЯ pg_expecto - ЗАВЕРШЕНА» без ERROR/FATAL

# 5. Collector работает без ошибок awk
sudo -u postgres /postgres/pg_expecto/sh/pg_expecto.sh 2>&1 | grep -c "asort never defined"
# ожидание: 0

# 6. Cron-задания на месте
sudo crontab -u postgres -l
# ожидание: pg_expecto_collector и pg_expecto_load_test

# 7. Реальный пароль в .pgpass (не заглушка)
sudo -u postgres head -n 3 /var/lib/postgresql/.pgpass
```

Проверка идемпотентности: повторный запуск роли должен давать
`failed=0`, инсталлятор и «Очистка sh/ и sql/» — `skipping`.

---

## Типовые ошибки и способы устранения

| Симптом | Причина | Решение |
|---|---|---|
| Инсталлятор: `peer authentication failed` / `FATAL: Peer authentication failed for user "postgres"`, «ЗАПОЛНЕНИЕ РЕПОЗИТОРИЯ» падает | В `pg_hba.conf` строка `local all all peer` перехватывает подключения до строк для `expecto_user` | Убедитесь, что таска «Локальная аутентификация по паролю» выполнена (`changed`) и запущен handler Reload. Проверьте `git log` — таска должна быть в `tasks/postgresql.yml` |
| Инсталлятор: `rc=2`, `cat: .pgpass: No such file or directory`, warning про group/world access | `.pgpass` не существовал или имел неверные права до запуска инсталлятора | Роль создаёт `.pgpass` (0600) до инсталлятора. Проверьте, что таска «Файл .pgpass (пароль по умолчанию…)» выполнилась до «Запуск инсталлятора» |
| `awk: line 24: function asort never defined` в выводе `pg_expecto.sh` | В системе по умолчанию mawk, не поддерживающий `asort` | Установите `gawk`: `apt-get install -y gawk` (роль делает это через `pg_expecto_os_packages`). При необходимости: `update-alternatives --set awk /usr/bin/gawk` |
| `CREATE EXTENSION pg_stat_statements` падает | Библиотека не в `shared_preload_libraries` | Убедитесь, что `pg_expecto_manage_pgconf: true` и выполнен handler рестарта (`flush_handlers` идёт до инсталлятора). Порядок `pg_stat_statements, pg_wait_sampling` важен по требованиям проекта |
| Таска «Смена пароля роли expecto_user» — `skipping` | Пароль не доставлен: в Variables осталась заглушка, перебившая credential/vault | Удалите `vault_pg_expecto_password` из Variables шаблона; реальный пароль — только через credential (AWX) или vault (Ansible) |
| Повторный прогон удаляет базы и статистику | `pg_expecto_reinstall: true` остался в Variables после первичной установки | Верните `pg_expecto_reinstall: false` в Variables шаблона |
| В AWX Credential Type: `'Secret' is not one of ['string', 'boolean']` | Старая версия AWX не знает тип `Secret` в Input configuration | Используйте `type: string` — значение всё равно шифруется после сохранения |
| Credential Type не появляется в списке при создании credential | Ошибка YAML в Input/Injector configuration или тип создан вне доступной организации | Проверьте отступы (2 пробела, без табов); пересоздайте тип в организации шаблона |
| `changed` у «Файл .pgpass (пароль по умолчанию…)» на каждом прогоне | Таска безусловно возвращает заглушку, затем «Безопасность» возвращает реальный пароль — harmless churn | Добавьте таске то же `when:`, что и у инсталлятора (`pg_expecto_reinstall | bool or expecto_db отсутствует`) |
| `changed` у «Каталог для отчётов» на каждом прогоне | Что-то (инсталлятор/collector) меняет атрибуты каталога между прогонами | Сверьте `stat -c '%U %G %a' /tmp/pg_expecto_reports` с параметрами таски; при необходимости скорректируйте `mode`/владельца |
| AWX: новый код роли не применяется, в логе старое имя таски | Проект не синхронизирован | Projects → Sync; проверьте, что SCM Revision сменился на свежий коммит |
| `[WARNING]: Database name has not been passed...` в таске проверки версии | Подключение к default-базе в prechecks | Информационное предупреждение, не влияет на результат |

---

## Безопасность

- Пароль `expecto_user` нигде не хранится открытым текстом: только в AWX
  credential (зашифрован после сохранения) или в Ansible vault.
- Таски с паролем выполняются с `no_log: true` — значение не попадает в логи
  прогона.
- `.pgpass` создаётся с правами `0600`, владелец — `postgres`.

## Лицензия

См. `LICENSE` в корне репозитория pg_expecto.
