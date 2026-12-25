#!/bin/bash
# Copyright 2026 Ринат (pg_expecto)
#
# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# You may obtain a copy of the License at
#
# http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.
#
#####################################################################################
# wal_archive_on.sh
# version 1.1
# 25.12.2026
#####################################################################################
# ВОЗОБНОВЛЕНИЕ АРХИВАЦИИ WAL ПОСЛЕ НАГРУЗОЧНОГО ТЕСТИРОВАНИЯ
#
# Что делает:
#   1. Считывает исходный archive_command из wal_archive_state.txt.
#   2. Выполняет ALTER SYSTEM SET archive_command = <сохраненное> + pg_reload_conf().
#   3. Проверяет фактическое применение значения через show archive_command.
#   4. Проверяет работоспособность архивации: pg_switch_wal() и рост archived_count
#      в pg_stat_archiver (первый сегмент должен уйти в архив).
#   5. Удаляет флаг WAL_ARCHIVE_SUSPENDED и state-файл.
#
# Идемпотентность:
#   - Без state-файла и с незаглушенным archive_command - просто выход 0.
#   - Без state-файла, но с заглушенным archive_command - WARNING и выход 1:
#     исходное значение неизвестно, требуется ручное вмешательство.
#
# Важно:
#   - В архиве существует разрыв за окно нагрузочного теста. Цепочки, созданные
#     ДО окна, восстановимы только до момента приостановки. Рекомендуется после
#     успешного возобновления архивации выполнить backup.sh --full - новая
#     цепочка будет полностью восстановима по архиву.
#   - WAL за окно теста не восстанавливается и не восполняется.
#####################################################################################

#Обработать код возврата
function exit_code {
ecode=$1
if [[ $ecode != 0 ]];
then
	ecode=$1
	LOG_FILE=$2
	ERR_FILE=$3

	echo 'TIMESTAMP : '$(date "+%d-%m-%Y %H:%M:%S") ' : ERROR : Details in '$ERR_FILE
	echo 'TIMESTAMP : '$(date "+%d-%m-%Y %H:%M:%S") ' : ERROR : Details in '$ERR_FILE >> $LOG_FILE

    exit $ecode
fi
}

script=$(readlink -f $0)
current_path=`dirname $script`

LOG_FILE=$current_path'/wal_archive.log'
ERR_FILE=$current_path'/wal_archive.err'

FLAG_FILE=$current_path'/WAL_ARCHIVE_SUSPENDED'
STATE_FILE=$current_path'/wal_archive_state.txt'

TRUE_COMMAND='/bin/true'
VERIFY_TIMEOUT=120        # сек ожидания подтверждения архивации первого сегмента

echo 'TIMESTAMP : '$(date "+%d-%m-%Y %H:%M:%S") ' : OK : ВОЗОБНОВЛЕНИЕ АРХИВАЦИИ WAL - СТАРТ'
echo 'TIMESTAMP : '$(date "+%d-%m-%Y %H:%M:%S") ' : OK : ВОЗОБНОВЛЕНИЕ АРХИВАЦИИ WAL - СТАРТ' >> $LOG_FILE

#####################################################################
# 1. АНАЛИЗ ТЕКУЩЕГО СОСТОЯНИЯ
current_command=$(psql -Aqtc 'show archive_command' 2>>$ERR_FILE)
exit_code $? $LOG_FILE $ERR_FILE

if [ ! -f "$STATE_FILE" ] && [ "$current_command" != "$TRUE_COMMAND" ];
then
	echo 'TIMESTAMP : '$(date "+%d-%m-%Y %H:%M:%S") ' : OK : АРХИВАЦИЯ WAL НЕ ПРИОСТАНАВЛИВАЛАСЬ - ВОЗОБНОВЛЕНИЕ НЕ ТРЕБУЕТСЯ'
	echo 'TIMESTAMP : '$(date "+%d-%m-%Y %H:%M:%S") ' : OK : АРХИВАЦИЯ WAL НЕ ПРИОСТАНАВЛИВАЛАСЬ - ВОЗОБНОВЛЕНИЕ НЕ ТРЕБУЕТСЯ' >> $LOG_FILE
	exit 0
fi

if [ ! -f "$STATE_FILE" ] && [ "$current_command" == "$TRUE_COMMAND" ];
then
	echo 'TIMESTAMP : '$(date "+%d-%m-%Y %H:%M:%S") ' : ERROR : ARCHIVE_COMMAND = '$TRUE_COMMAND', НО STATE-ФАЙЛ '$STATE_FILE' ОТСУТСТВУЕТ - ИСХОДНОЕ ЗНАЧЕНИЕ НЕИЗВЕСТНО, ТРЕБУЕТСЯ РУЧНОЕ ВМЕШАТЕЛЬСТВО'
	echo 'TIMESTAMP : '$(date "+%d-%m-%Y %H:%M:%S") ' : ERROR : ARCHIVE_COMMAND = '$TRUE_COMMAND', НО STATE-ФАЙЛ '$STATE_FILE' ОТСУТСТВУЕТ - ИСХОДНОЕ ЗНАЧЕНИЕ НЕИЗВЕСТНО, ТРЕБУЕТСЯ РУЧНОЕ ВМЕШАТЕЛЬСТВО' >> $LOG_FILE
	exit 1
fi

saved_command=$(sed -n '2p' $STATE_FILE)
if [ -z "$saved_command" ];
then
	echo 'TIMESTAMP : '$(date "+%d-%m-%Y %H:%M:%S") ' : ERROR : STATE-ФАЙЛ '$STATE_FILE' ПУСТ - ТРЕБУЕТСЯ РУЧНОЕ ВМЕШАТЕЛЬСТВО'
	echo 'TIMESTAMP : '$(date "+%d-%m-%Y %H:%M:%S") ' : ERROR : STATE-ФАЙЛ '$STATE_FILE' ПУСТ - ТРЕБУЕТСЯ РУЧНОЕ ВМЕШАТЕЛЬСТВО' >> $LOG_FILE
	exit 1
fi

saved_time=$(sed -n '1p' $STATE_FILE)
saved_command=$(sed -n '2p' $STATE_FILE)

echo 'TIMESTAMP : '$(date "+%d-%m-%Y %H:%M:%S") ' : OK : ИСХОДНЫЙ ARCHIVE_COMMAND ( '$saved_time' ) = '$saved_command
echo 'TIMESTAMP : '$(date "+%d-%m-%Y %H:%M:%S") ' : OK : ИСХОДНЫЙ ARCHIVE_COMMAND ( '$saved_time' ) = '$saved_command >> $LOG_FILE

if [ "$current_command" != "$TRUE_COMMAND" ];
then
	# Приостановки нет, но state-файл остался - просто подчистим и выйдем
	echo 'TIMESTAMP : '$(date "+%d-%m-%Y %H:%M:%S") ' : WARNING : ARCHIVE_COMMAND УЖЕ ВОССТАНОВЛЕН - ПОДЧИСТКА STATE-ФАЙЛА И ФЛАГА'
	echo 'TIMESTAMP : '$(date "+%d-%m-%Y %H:%M:%S") ' : WARNING : ARCHIVE_COMMAND УЖЕ ВОССТАНОВЛЕН - ПОДЧИСТКА STATE-ФАЙЛА И ФЛАГА' >> $LOG_FILE
	rm -f $FLAG_FILE $STATE_FILE
	exit 0
fi

#####################################################################
# 2. ВОССТАНОВИТЬ ARCHIVE_COMMAND
# ПРИМЕЧАНИЕ: подстановка psql-переменных (:'var') НЕ работает в -c,
# поэтому SQL передаём через stdin (heredoc). Кавычки вокруг 'EOF'
# отключают bash-подстановки внутри heredoc - %f, %p и ! проходят без изменений.
psql -v arc="$saved_command" >> $LOG_FILE 2>>$ERR_FILE <<'EOF'
ALTER SYSTEM SET archive_command = :'arc';
EOF
exit_code $? $LOG_FILE $ERR_FILE

psql -Aqtc 'select pg_reload_conf()' >> $LOG_FILE 2>>$ERR_FILE
exit_code $? $LOG_FILE $ERR_FILE

#####################################################################
# 3. ПРОВЕРИТЬ ПРИМЕНЕНИЕ ЗНАЧЕНИЯ
restored_command=''
timer=0
while [ $timer -lt 30 ];
do
	restored_command=$(psql -Aqtc 'show archive_command' 2>>$ERR_FILE)
	if [ "$restored_command" == "$saved_command" ];
	then
		break
	fi
	sleep 2
	let "timer=timer+2"
done

if [ "$restored_command" != "$saved_command" ];
then
	echo 'TIMESTAMP : '$(date "+%d-%m-%Y %H:%M:%S") ' : ERROR : ВОССТАНОВЛЕНИЕ ARCHIVE_COMMAND НЕ ПОДТВЕРЖДЕНО - ТРЕБУЕТСЯ РУЧНАЯ ПРОВЕРКА'
	echo 'TIMESTAMP : '$(date "+%d-%m-%Y %H:%M:%S") ' : ERROR : ВОССТАНОВЛЕНИЕ ARCHIVE_COMMAND НЕ ПОДТВЕРЖДЕНО - ТРЕБУЕТСЯ РУЧНАЯ ПРОВЕРКА' >> $LOG_FILE
	exit 1
fi

echo 'TIMESTAMP : '$(date "+%d-%m-%Y %H:%M:%S") ' : OK : ARCHIVE_COMMAND ВОССТАНОВЛЕН И ПРИМЕНЕН'
echo 'TIMESTAMP : '$(date "+%d-%m-%Y %H:%M:%S") ' : OK : ARCHIVE_COMMAND ВОССТАНОВЛЕН И ПРИМЕНЕН' >> $LOG_FILE

#####################################################################
# 4. ПРОВЕРИТЬ РАБОТОСПОСОБНОСТЬ АРХИВАЦИИ ( ПЕРВЫЙ СЕГМЕНТ ДОЛЖЕН УЙТИ В АРХИВ )
archived_before=$(psql -Aqtc 'select coalesce(archived_count,0) from pg_stat_archiver' 2>>$ERR_FILE)
exit_code $? $LOG_FILE $ERR_FILE

echo 'TIMESTAMP : '$(date "+%d-%m-%Y %H:%M:%S") ' : OK : ПЕРЕКЛЮЧЕНИЕ WAL-СЕГМЕНТА ДЛЯ ПРОВЕРКИ АРХИВАЦИИ'
echo 'TIMESTAMP : '$(date "+%d-%m-%Y %H:%M:%S") ' : OK : ПЕРЕКЛЮЧЕНИЕ WAL-СЕГМЕНТА ДЛЯ ПРОВЕРКИ АРХИВАЦИИ' >> $LOG_FILE

psql -Aqtc 'select pg_switch_wal()' >> $LOG_FILE 2>>$ERR_FILE
exit_code $? $LOG_FILE $ERR_FILE

verified='0'
timer=0
while [ $timer -lt $VERIFY_TIMEOUT ];
do
	archived_now=$(psql -Aqtc 'select coalesce(archived_count,0) from pg_stat_archiver' 2>>$ERR_FILE)
	exit_code $? $LOG_FILE $ERR_FILE

	if [ "$archived_now" -gt "$archived_before" ];
	then
		verified='1'
		break
	fi
	sleep 2
	let "timer=timer+2"
done

if [ "$verified" != "1" ];
then
	echo 'TIMESTAMP : '$(date "+%d-%m-%Y %H:%M:%S") ' : WARNING : РОСТ ARCHIVED_COUNT НЕ ПОДТВЕРЖДЕН ЗА '$VERIFY_TIMEOUT' СЕК - ПРОВЕРЬТЕ pg_stat_archiver И '$ERR_FILE
	echo 'TIMESTAMP : '$(date "+%d-%m-%Y %H:%M:%S") ' : WARNING : РОСТ ARCHIVED_COUNT НЕ ПОДТВЕРЖДЕН ЗА '$VERIFY_TIMEOUT' СЕК - ПРОВЕРЬТЕ pg_stat_archiver И '$ERR_FILE >> $LOG_FILE
else
	echo 'TIMESTAMP : '$(date "+%d-%m-%Y %H:%M:%S") ' : OK : АРХИВАЦИЯ WAL РАБОТАЕТ ( ARCHIVED_COUNT: '$archived_before' -> '$archived_now' )'
	echo 'TIMESTAMP : '$(date "+%d-%m-%Y %H:%M:%S") ' : OK : АРХИВАЦИЯ WAL РАБОТАЕТ ( ARCHIVED_COUNT: '$archived_before' -> '$archived_now' )' >> $LOG_FILE
fi

#####################################################################
# 5. ПОДЧИСТКА ФЛАГА И STATE-ФАЙЛА
rm -f $FLAG_FILE $STATE_FILE

echo 'TIMESTAMP : '$(date "+%d-%m-%Y %H:%M:%S") ' : OK : ВОЗОБНОВЛЕНИЕ АРХИВАЦИИ WAL - ЗАВЕРШЕНО'
echo 'TIMESTAMP : '$(date "+%d-%m-%Y %H:%M:%S") ' : WARNING : В АРХИВЕ СУЩЕСТВУЕТ РАЗРЫВ ЗА ОКНО НАГРУЗОЧНОГО ТЕСТА - РЕКОМЕНДУЕТСЯ ВЫПОЛНИТЬ backup.sh --full'
echo 'TIMESTAMP : '$(date "+%d-%m-%Y %H:%M:%S") ' : OK : ВОЗОБНОВЛЕНИЕ АРХИВАЦИИ WAL - ЗАВЕРШЕНО' >> $LOG_FILE
echo 'TIMESTAMP : '$(date "+%d-%m-%Y %H:%M:%S") ' : WARNING : В АРХИВЕ СУЩЕСТВУЕТ РАЗРЫВ ЗА ОКНО НАГРУЗОЧНОГО ТЕСТА - РЕКОМЕНДУЕТСЯ ВЫПОЛНИТЬ backup.sh --full' >> $LOG_FILE

exit 0
