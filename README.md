# TP4 JEE : Kafka, Spring Cloud Stream et Kafka Streams

Application Spring Boot qui produit, consomme et analyse en temps réel des événements de visite de pages (`PageEvent`) avec **Apache Kafka**, **Spring Cloud Stream** et **Kafka Streams**, puis affiche les résultats dans une page web en temps réel.

## Technologies

- Java 17, Spring Boot 4.0.10
- Spring Cloud Stream 2025.1.5 (binders `kafka` et `kafka-streams`)
- Kafka Streams 4.1.2
- Docker : `confluentinc/cp-zookeeper:7.3.0` et `confluentinc/cp-kafka:7.3.0`
- Front : HTML + [Smoothie Charts](http://smoothiecharts.org/) + Server-Sent Events

## Architecture

```
                 /publish (RestController + StreamBridge)
                              |
                              v
   T2  ------------------>  pageEventConsumer   (affiche les événements dans la console)

   pageEventSupplier  ---> T3  (un PageEvent toutes les 200 ms)
                            |
                            v
                     KStreamFunction (Kafka Streams)
                     filter duration > 100
                     groupBy page, fenêtre de 5 s, count
                            |
                            +---> T4            (comptages par page)
                            +---> count-store   (state store interrogé par /analytics)
                                        |
                                        v
                            /analytics (SSE)  --->  index.html (graphe temps réel)
```

## Modèle

```java
public record PageEvent(String name, String user, Date date, long duration) {}
```

## Configuration des topics (`application.properties`)

| Binding | Topic | Rôle |
|---|---|---|
| `pageEventConsumer-in-0` | T2 | Consumer |
| `pageEventSupplier-out-0` | T3 | Supplier (toutes les 200 ms) |
| `KStreamFunction-in-0` | T3 | Entrée Kafka Streams |
| `KStreamFunction-out-0` | T4 | Sortie Kafka Streams |

## Lancer le projet

```bash
# 1. Démarrer ZooKeeper et le broker Kafka
docker compose up -d

# 2. Lancer l'application Spring Boot (depuis IntelliJ ou en ligne de commande)
./mvnw spring-boot:run
```

Endpoints :

| URL | Description |
|---|---|
| `http://localhost:8080/publish?name=P1&topic=T2` | Publie un `PageEvent` dans un topic via `StreamBridge` |
| `http://localhost:8080/analytics` | Flux SSE des comptages par page (une mise à jour par seconde) |
| `http://localhost:8080/` | Page web avec le graphe temps réel |

---

## Captures d'écran

### 1. Fichier `compose.yml`

Définition des deux conteneurs : `zookeeper` et `broker` (Kafka exposé sur le port 9092).

<p align="center">
  <img src="screenShots/1-docker-compose-yml.png" alt="compose.yml" width="500">
</p>

### 2. Démarrage avec `docker compose up`

Le broker vérifie que ZooKeeper est disponible, puis démarre.

<p align="center">
  <img src="screenShots/2-docker-compose-up.png" alt="docker compose up" width="800">
</p>

### 3. Conteneurs ZooKeeper et broker en cours d'exécution

<p align="center">
  <img src="screenShots/3-docker-zookeeper-broker.png" alt="Conteneurs Docker" width="800">
</p>

### 4. Test avec `kafka-console-producer` et `kafka-console-consumer`

Les messages tapés dans le producer (à gauche) sont reçus par le consumer (à droite) sur le topic T1.

<p align="center">
  <img src="screenShots/4-docker-kafka-console-producer-consumer.png" alt="Console producer et consumer" width="800">
</p>

### 5. Producer via RestController et StreamBridge

L'appel à `/publish?name=P1&topic=T2` renvoie le `PageEvent` créé (à gauche), et le console-consumer sur T2 le reçoit (à droite).

<p align="center">
  <img src="screenShots/5-publish-restcontroller.png" alt="Publish RestController" width="800">
</p>

### 6. Consumer (`pageEventConsumer`)

Le Consumer écoute T2 et affiche chaque `PageEvent` reçu dans la console. Les deux événements affichés sont ceux publiés à l'étape 5 (`duration=2255` et `duration=1253`).

<p align="center">
  <img src="screenShots/6-pageEventConsumer.png" alt="Consumer" width="800">
</p>

### 7. Supplier (`pageEventSupplier`)

Le Supplier génère un `PageEvent` aléatoire (page P1/P2, utilisateur U1/U2) et l'envoie dans T3. Les horodatages à droite montrent un envoi toutes les 200 ms environ (`fixed-delay=200`).

<p align="center">
  <img src="screenShots/7-pageEventSupplier.png" alt="Supplier" width="800">
</p>

### 8. Kafka Streams : traitement en temps réel

À gauche, les événements bruts en entrée (T3). À droite, les comptages par page calculés par `KStreamFunction` en sortie (T4).

Le compteur monte pendant une fenêtre (`P1 11`, `P2 13`) puis retombe à une petite valeur au début de la fenêtre suivante (`P2 2`, `P1 3`) : le comptage se fait bien par **fenêtre de 5 secondes**, et non en cumul.

```java
input.filter((k, v) -> v.duration() > 100)
     .map((k, v) -> new KeyValue<>(v.name(), v.duration()))
     .groupByKey(Grouped.with(Serdes.String(), Serdes.Long()))
     .windowedBy(TimeWindows.ofSizeWithNoGrace(Duration.ofSeconds(5)))
     .count(Materialized.as("count-store"))
     .toStream()
     .map((k, v) -> new KeyValue<>(k.key(), v));
```

<p align="center">
  <img src="screenShots/8-kafka-streams.png" alt="Kafka Streams" width="800">
</p>

### 9. Application web : analytics en temps réel

À gauche, le flux SSE de `/analytics` : chaque seconde, le contrôleur interroge le state store `count-store` (Interactive Queries) et renvoie les comptages de la fenêtre en cours. À droite, `index.html` reçoit ce flux avec `EventSource` et trace les courbes en temps réel (P1 en vert, P2 en rouge).

Une ligne comme `data:{"P2":1}` sans P1 apparaît juste après un changement de fenêtre, quand aucun événement P1 n'est encore arrivé dans la nouvelle fenêtre. La page l'affiche alors comme 0.

<p align="center">
  <img src="screenShots/9-analytics.png" alt="Analytics temps réel" width="800">
</p>
