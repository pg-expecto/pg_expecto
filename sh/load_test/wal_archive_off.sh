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
# wal_archive_off.sh
# version 1.0
# 25.12.2026
#####################################################################################
# ПРИОСТАНОВКА АРХИВАЦИИ WAL НА ВРЕМЯ НАГРУЗОЧНОГО ТЕСТИРОВАНИЯ
#
# Что делает:
#   1. Проверяет идемпотентность (флаг WAL_ARCHIVE_SUSPENDED) - повторный вызов безопасен.
#   2. Считывает текущие archive_mode и archive_command из pg_settings.
#   3. Дожимает очередь архивации: pg_switch_wal() + ожидание опустошения *.ready,
#      чтобы к моменту приостановки архив содержал все сегменты до текущего LSN.
#   4. Сохраняет исходный archive_command в wal_archive_state.txt
#      (для восстановления wal_archive_on.sh).
#   5. Выполняет ALTER SYSTEM SET archive_command = '/bin/true' + pg_reload_conf().
#      Перезагрузка сервера НЕ требуется (archive_command - контекст SIGHUP).
#   6. Проверяет, что новый archive_command реально применился; при неудаче -
#      автоматический откат к исходному значению и выход с ошибкой.
#
# Важно:
#   - Кластер продолжит генерировать WAL; /bin/true возвращает 0, поэтому
#     сегменты помечаются .done и pg_wal ротируется штатно (не растет).
#   - На время окна приостановки архив НЕ пополняется: PITR по цепочкам,
#     созданным ДО окна, возможен только до момента приостановки.
#   - Запуск выполняется от пользователя ОС postgres.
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
DRAIN_TIMEOUT=120        # сек ожидания опустошения очереди архивации
APPLY_TIMEOUT=30        # сек ожидания применения конфигурации после pg_reload_conf()

echo 'TIMESTAMP : '$(date "+%d-%m-%Y %H:%M:%S") ' : OK : ПРИОСТАНОВКА АРХИВАЦИИ WAL - СТАРТ'
echo 'TIMESTAMP : '$(date "+%d-%m-%Y %H:%M:%S") ' : OK : ПРИОСТАНОВКА АРХИВАЦИИ WAL - СТАРТ' >> $LOG_FILE

#####################################################################
# 1. ИДЕМПОТЕНТНОСТЬ: УЖЕ ПРИОСТАНОВЛЕНА ?
if [ -f "$FLAG_FILE" ];
then
	echo 'TIMESTAMP : '$(date "+%d-%m-%Y %H:%M:%S") ' : OK : АРХИВАЦИЯ WAL УЖЕ ПРИОСТАНОВЛЕНА - ПРОПУСК'
	echo 'TIMESTAMP : '$(date "+%d-%m-%Y %H:%M:%S") ' : OK : АРХИВАЦИЯ WAL УЖЕ ПРИОСТАНОВЛЕНА - ПРОПУСК' >> $LOG_FILE
	exit 0
fi

#####################################################################
# 2. ТЕКУЩИЕ ПАРАМЕТРЫ АРХИВАЦИИ
archive_mode=$(psql -Aqtc 'show archive_mode' 2>>$ERR_FILE)
exit_code $? $LOG_FILE $ERR_FILE

if [ "$archive_mode" != "on" ];
then
	echo 'TIMESTAMP : '$(date "+%d-%m-%Y %H:%M:%S") ' : ERROR : ARCHIVE_MODE = '$archive_mode' - ПРИОСТАНОВКА НЕ ТРЕБУЕТСЯ ИЛИ КОНФИГУРАЦИЯ НЕОЖИДАННА'
	echo 'TIMESTAMP : '$(date "+%d-%m-%Y %H:%M:%S") ' : ERROR : ARCHIVE_MODE = '$archive_mode' - ПРИОСТАНОВКА НЕ ТРЕБУЕТСЯ ИЛИ КОНФИГУРАЦИЯ НЕОЖИДАННА' >> $LOG_FILE
	exit 1
fi

current_command=$(psql -Aqtc 'show archive_command' 2>>$ERR_FILE)
exit_code $? $LOG_FILE $ERR_FILE
echo 'TIMESTAMP : '$(date "+%d-%m-%Y %H:%M:%S") ' : OK : ТЕКУЩИЙ ARCHIVE_COMMAND = '$current_command
echo 'TIMESTAMP : '$(date "+%d-%m-%Y %H:%M:%S") ' : OK : ТЕКУЩИЙ ARCHIVE_COMMAND = '$current_command >> $LOG_FILE

# Если archive_command уже заглушен (например, после сбоя с потерей state-файла) -
# просто восстановим флаг, значение не трогаем
if [ "$current_command" == "$TRUE_COMMAND" ];
then
	touch $FLAG_FILE
	echo 'TIMESTAMP : '$(date "+%d-%m-%Y %H:%M:%S") ' : WARNING : ARCHIVE_COMMAND УЖЕ = '$TRUE_COMMAND' - ФЛАГ ВОССТАНОВЛЕН, ИСХОДНОЕ ЗНАЧЕНИЕ НЕИЗВЕСТНО'
	echo 'TIMESTAMP : '$(date "+%d-%m-%Y %H:%M:%S") ' : WARNING : ARCHIVE_COMMAND УЖЕ = '$TRUE_COMMAND' - ФЛАГ ВОССТАНОВЛЕН, ИСХОДНОЕ ЗНАЧЕНИЕ НЕИЗВЕСТНО' >> $LOG_FILE
	exit 0
fi

pgdata=$(psql -Aqtc 'show data_directory' 2>>$ERR_FILE)
exit_code $? $LOG_FILE $ERR_FILE

#####################################################################
# 3. ДОЖАТЬ ОЧЕРЕДЬ АРХИВАЦИИ (СЕГМЕНТЫ В *.READY ДОЛЖНЫ УЙТИ В АРХИВ)
echo 'TIMESTAMP : '$(date "+%d-%m-%Y %H:%M:%S") ' : OK : ПЕРЕКЛЮЧЕНИЕ WAL-СЕГМЕНТА ДЛЯ ЗАВЕРШЕНИЯ АРХИВАЦИИ'
echo 'TIMESTAMP : '$(date "+%d-%m-%Y %H:%M:%S") ' : OK : ПЕРЕКЛЮЧЕНИЕ WAL-СЕГМЕНТА ДЛЯ ЗАВЕРШЕНИЯ АРХИВАЦИИ' >> $LOG_FILE

psql -Aqtc 'select pg_switch_wal()' >> $LOG_FILE 2>>$ERR_FILE
exit_code $? $LOG_FILE $ERR_FILE

drained='0'
timer=0
while [ $timer -lt $DRAIN_TIMEOUT ];
do
	ready_count=$(find $pgdata'/pg_wal/archive_status' -name '*.ready' 2>/dev/null | wc -l)
	if [ "$ready_count" -eq 0 ];
	then
		drained='1'
		break
	fi
	sleep 2
	let "timer=timer+2"
done

if [ "$drained" != "1" ];
then
	echo 'TIMESTAMP : '$(date "+%d-%m-%Y %H:%M:%S") ' : WARNING : ОЧЕРЕДЬ АРХИВАЦИИ НЕ ОПУСТОЛА ЗА '$DRAIN_TIMEOUT' СЕК ( '$ready_count' СЕГМЕНТОВ В *.READY ) - ПРОДОЛЖАЕМ'
	echo 'TIMESTAMP : '$(date "+%d-%m-%Y %H:%M:%S") ' : WARNING : ОЧЕРЕДЬ АРХИВАЦИИ НЕ ОПУСТОЛА ЗА '$DRAIN_TIMEOUT' СЕК ( '$ready_count' СЕГМЕНТОВ В *.READY ) - ПРОДОЛЖАЕМ' >> $LOG_FILE
else
	echo 'TIMESTAMP : '$(date "+%d-%m-%Y %H:%M:%S") ' : OK : ОЧЕРЕДЬ АРХИВАЦИИ ОПУСТОШЕНА - АРХИВ АКТУАЛЕН НА МОМЕНТ ПРИОСТАНОВКИ'
	echo 'TIMESTAMP : '$(date "+%d-%m-%Y %H:%M:%S") ' : OK : ОЧЕРЕДЬ АРХИВАЦИИ ОПУСТОШЕНА - АРХИВ АКТУАЛЕН НА МОМЕНТ ПРИОСТАНОВКИ' >> $LOG_FILE
fi

#####################################################################
# 4. СОХРАНИТЬ ИСХОДНОЕ ЗНАЧЕНИЕ ARCHIVE_COMMAND
echo "$(date "+%d-%m-%Y %H:%M:%S")" > $STATE_FILE
echo "$current_command" >> $STATE_FILE

echo 'TIMESTAMP : '$(date "+%d-%m-%Y %H:%M:%S") ' : OK : ИСХОДНЫЙ ARCHIVE_COMMAND СОХРАНЕН В '$STATE_FILE
echo 'TIMESTAMP : '$(date "+%d-%m-%Y %H:%M:%S") ' : OK : ИСХОДНЫЙ ARCHIVE_COMMAND СОХРАНЕН В '$STATE_FILE >> $LOG_FILE

#####################################################################
# 5. ЗАГЛУШИТЬ АРХИВАЦИЮ (ALTER SYSTEM + RELOAD, БЕЗ РЕСТАРТА)
psql -Aqtc "ALTER SYSTEM SET archive_command = '$TRUE_COMMAND'" >> $LOG_FILE 2>>$ERR_FILE
exit_code $? $LOG_FILE $ERR_FILE

psql -Aqtc 'select pg_reload_conf()' >> $LOG_FILE 2>>$ERR_FILE
exit_code $? $LOG_FILE $ERR_FILE

#####################################################################
# 6. ПРОВЕРИТЬ ПРИМЕНЕНИЕ; ПРИ НЕУДАЧЕ - ОТКАТ
new_command=''
timer=0
while [ $timer -lt $APPLY_TIMEOUT ];
do
	new_command=$(psql -Aqtc 'show archive_command' 2>>$ERR_FILE)
	if [ "$new_command" == "$TRUE_COMMAND" ];
	then
		break
	fi
	sleep 2
	let "timer=timer+2"
done

if [ "$new_command" != "$TRUE_COMMAND" ];
then
	echo 'TIMESTAMP : '$(date "+%d-%m-%Y %H:%M:%S") ' : ERROR : ARCHIVE_COMMAND НЕ ПРИМЕНИЛСЯ - ОТКАТ К ИСХОДНОМУ ЗНАЧЕНИЮ'
	echo 'TIMESTAMP : '$(date "+%d-%m-%Y %H:%M:%S") ' : ERROR : ARCHIVE_COMMAND НЕ ПРИМЕНИЛСЯ - ОТКАТ К ИСХОДНОМУ ЗНАЧЕНИЮ' >> $LOG_FILE

	psql -v arc="$current_command" -c "ALTER SYSTEM SET archive_command = :'arc'" >> $LOG_FILE 2>>$ERR_FILE
	psql -Aqtc 'select pg_reload_conf()' >> $LOG_FILE 2>>$ERR_FILE
	rm -f $STATE_FILE

	echo 'TIMESTAMP : '$(date "+%d-%m-%Y %H:%M:%S") ' : ERROR : ПРИОСТАНОВКА АРХИВАЦИИ WAL - НЕ ВЫПОЛНЕНА'
	echo 'TIMESTAMP : '$(date "+%d-%m-%Y %H:%M:%S") ' : ERROR : ПРИОСТАНОВКА АРХИВАЦИИ WAL - НЕ ВЫПОЛНЕНА' >> $LOG_FILE
	exit 1
fi

touch $FLAG_FILE

echo 'TIMESTAMP : '$(date "+%d-%m-%Y %H:%M:%S") ' : OK : АРХИВАЦИЯ WAL ПРИОСТАНОВЛЕНА ( ARCHIVE_COMMAND = '$TRUE_COMMAND' )'
echo 'TIMESTAMP : '$(date "+%d-%m-%Y %H:%M:%S") ' : WARNING : PITR ПО ЦЕПОЧКАМ, СОЗДАННЫМ ДО НАЧАЛА ОКНА, ВОЗМОЖЕН ТОЛЬКО ДО МОМЕНТА ПРИОСТАНОВКИ'
echo 'TIMESTAMP : '$(date "+%d-%m-%Y %H:%M:%S") ' : OK : АРХИВАЦИЯ WAL ПРИОСТАНОВЛЕНА ( ARCHIVE_COMMAND = '$TRUE_COMMAND' )' >> $LOG_FILE
echo 'TIMESTAMP : '$(date "+%d-%m-%Y %H:%M:%S") ' : WARNING : PITR ПО ЦЕПОЧКАМ, СОЗДАННЫМ ДО НАЧАЛА ОКНА, ВОЗМОЖЕН ТОЛЬКО ДО МОМЕНТА ПРИОСТАНОВКИ' >> $LOG_FILE

exit 0
