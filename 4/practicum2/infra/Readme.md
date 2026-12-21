## Практическая работа: Настройка Debezium Connector для PostgreSQL и Apache Kafka (CDC)
В этой практической работе вы будете настраивать Debezium Connector для передачи данных из базы данных PostgreSQL в Apache Kafka с использованием механизма Change Data Capture (CDC). 
Цель практической работы — закрепить знания о работе с коннекторами, а также научиться собирать и анализировать метрики.
Задание 1. Настройка Debezium Connector для PostgreSQL
Задание 2. Мониторинг и анализ метрик


## Решение
за основу был взят темплейт из лекций - от версий пахнет нафталином 

## Компоненты и их взаимосвязи
- **PostgreSQL**: источник данных
- **Apache Kafka**: кластер брокеров сообщений
- **Schema Registry**: хранение и управление схемами данных
- **Kafka Connect**: загружает плагин debezium для pgsql connector
- **Prometheus**: сбор jmx метрик
- **Grafana**: визуализация метрик, полученных из прометея
- **Kafka UI / Debezium UI**: веб-интерфейсы для kafka, debezium

## Настройки Debezium Connector
конфигурация в файле `connector.json` :
- `connector.class`: `io.debezium.connector.postgresql.PostgresConnector` - плагин pgsql
- `table.include.list`: `public.users,public.orders` - отслеживаем только orders,users
- `topic.prefix`: `dbserver1` - префикс для топиков
- `transforms`: `unwrap` с типом `io.debezium.transforms.ExtractNewRecordState` - трансфаци 
- `key.converter` / `value.converter`: `org.apache.kafka.connect.json.JsonConverter` - в формате JSON для питона

## Запуск

# 1. сборка и запуск
docker compose up -d --build

# 4. ждем 60 секунд
уже не ждем - хелвс чеки

# 5. регистрируем коннектор
curl -X POST -H "Content-Type: application/json" --data @connector.json http://localhost:8083/connectors | jq

# 6. проверяем статус
curl -s http://localhost:8083/connectors/pg-connector/status | jq

# 7. проверяем топики
docker exec -it kafka-0 kafka-topics.sh --bootstrap-server localhost:9092 --list

# 8. запускаем consumer и ждем вывода
python3 ./consumer.py

# 9. prometheus/grafana/kafka-ui/debezium-ui  
http://ext_ip:9090
http://ext_ip:3000 креды дефолтные
http://ext_ip:8085 
http://ext_ip:8082 

# 10. даем жару без регистрации и смс - смотрим в графану
#100 пользователей циклом

for i in $(seq 1 100); do
  docker exec -it postgres psql -U postgres-user -d customers -c \
    "INSERT INTO users (name, email) VALUES ('User $i', 'user$i@test.com');"
done

#200 заказов

for i in $(seq 1 200); do
  user_id=$(( (RANDOM % 100) + 1 ))
  docker exec -it postgres psql -U postgres-user -d customers -c \
    "INSERT INTO orders (user_id, product_name, quantity) VALUES ($user_id, 'Product $i', $((RANDOM % 10 + 1)));"
done

