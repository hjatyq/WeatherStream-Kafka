# 🌤️ Weather Data Processing avec Kafka Streams

Cette application Kafka Streams traite en temps réel les données météorologiques collectées par différentes stations.  
Chaque station publie ses mesures dans Kafka au format :station,temperature,humidity


---

## 🎯 Objectifs

✅ Lire les données depuis le topic **`weather-data`**  
✅ Filtrer les relevés avec une température **> 30°C**  
✅ Convertir les températures en **Fahrenheit**  
✅ Grouper les données par **station**  
✅ Calculer la **température moyenne** et l’**humidité moyenne**  
✅ Publier les résultats dans **`station-averages`**

---

## 🛠️ Prérequis

- ☕ **Java 11+** ou **Java 17**
- 🛠 **Maven** ou **Gradle**
- 🐳 **Docker & Docker Compose**
- 🌀 **Apache Kafka**

---

## 🚀 1. Lancer l’infrastructure Kafka avec Docker

Créer un fichier **`docker-compose.yml`** :

```yaml
version: '3.8'
services:
  zookeeper:
    image: confluentinc/cp-zookeeper:7.3.0
    environment:
      ZOOKEEPER_CLIENT_PORT: 2181
    ports:
      - "2181:2181"

  kafka:
    image: confluentinc/cp-kafka:7.3.0
    depends_on:
      - zookeeper
    ports:
      - "9092:9092"
    environment:
      KAFKA_BROKER_ID: 1
      KAFKA_ZOOKEEPER_CONNECT: zookeeper:2181
      KAFKA_ADVERTISED_LISTENERS: PLAINTEXT://localhost:9092
      KAFKA_OFFSETS_TOPIC_REPLICATION_FACTOR: 1
```

👉 Lancer Kafka :

```yaml
    docker-compose up -d
```
📌 2. Créer les topics

```yaml

  docker exec -it <kafka_container_id> kafka-topics \
  --create --topic weather-data \
  --bootstrap-server localhost:9092 --partitions 1 --replication-factor 1

  docker exec -it <kafka_container_id> kafka-topics \
  --create --topic station-averages \
  --bootstrap-server localhost:9092 --partitions 1 --replication-factor 1
```

🖥️ 3. Lancer l’application Kafka Streams

🌡️ 4. Tester l’application
✍️ Envoyer des relevés météo
```yaml
docker exec -it <kafka_container_id> kafka-console-producer \
--broker-list localhost:9092 --topic weather-data
```

🔎 Lire les résultats

```yaml
docker exec -it <kafka_container_id> kafka-console-consumer \
--bootstrap-server localhost:9092 \
--topic station-averages \
--from-beginning
```

🛑 5. Arrêt de l’infrastructure
docker-compose down

📚 Notes

🔹 Utilisation de KStream pour lire et transformer les données

🔹 Filtrage des températures > 30°C

🔹 Conversion en Fahrenheit

🔹 Agrégation par station avec KGroupedStream.aggregate()

🔹 Écriture des résultats dans station-averages