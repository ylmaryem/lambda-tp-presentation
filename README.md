# Architecture Lambda - Guide d'Implémentation

## Table des matières
- [Introduction](#introduction)
- [Prérequis](#prérequis)
- [1. Préparation de l'environnement Docker](#1-préparation-de-lenvironnement-docker)
- [2. Génération du flux Kafka](#2-génération-du-flux-kafka)
- [3. Batch Layer](#3-batch-layer--traitement-des-données-historiques)
- [4. Speed Layer](#4-speed-layer--ingestion-temps-réel)
- [5. Vérification Elasticsearch](#5-vérification-et-gestion-de-lindex-elasticsearch)
- [6. Configuration Kibana](#6-création-du-data-view-dans-kibana)
- [Dépannage](#dépannage)

---

## Introduction

Ce projet implémente une **architecture Lambda** complète pour le traitement de données en temps réel et en batch. L'architecture combine :
- **Batch Layer** : Traitement de données historiques avec Apache Spark
- **Speed Layer** : Ingestion temps réel via Kafka et Elasticsearch
- **Serving Layer** : Visualisation avec Kibana

---

## Prérequis

Assurez-vous d'avoir installé les outils suivants :

| Outil | Version | Installation |
|-------|---------|--------------|
| Docker | 24.x | [docker.com](https://www.docker.com/) |
| Docker Compose | 3.8+ | Inclus avec Docker Desktop |
| Python | 3.13 | [python.org](https://www.python.org/) |

### Dépendances Python

Installez les librairies nécessaires :

```bash
pip install kafka-python faker pyspark elasticsearch
```

---

## 1. Préparation de l'environnement Docker

### Stack technique

| Service | Version | Port | Rôle |
|---------|---------|------|------|
| Kafka (Confluent) | 7.4.0 | 9092 | Message broker temps réel |
| Zookeeper | 7.4.0 | 2181 | Gestion cluster Kafka |
| Elasticsearch | 8.9.0 | 9200 | Stockage et indexation |
| Kibana | 8.9.0 | 5601 | Visualisation des données |

### Étapes d'installation

1. **Créer le fichier `docker-compose.yml`** avec la configuration des services Kafka, Zookeeper, Elasticsearch et Kibana.

2. **Lancer les conteneurs** :
   ```bash
   docker-compose up -d
   ```

3. **Vérifier que tous les services sont actifs** :
   ```bash
   docker ps
   ```

   Vous devriez voir 4 conteneurs en état `Up`.

---

## 2. Génération du flux Kafka

### Description

Le fichier **`producer.py`** simule un flux d'événements en temps réel.

### Fonctionnalités

- Génère des événements aléatoires : `click`, `purchase`, `view`
- Attributs générés : `user_id`, `event_type`, `amount`, `country`, `timestamp`
- Envoie les événements au topic Kafka `events` toutes les secondes

### Librairies utilisées

| Librairie | Version | Rôle |
|-----------|---------|------|
| kafka-python | 2.x | Communication avec Kafka |
| Faker | 19.x | Génération de données fictives |

### Exécution

```bash
python producer.py
```

**Sortie attendue** : Messages de confirmation d'envoi vers Kafka.

---

## 3. Batch Layer – Traitement des données historiques

### Description

Le fichier **`spark_batch.py`** traite les données historiques stockées dans un fichier CSV.

### Fonctionnalités

- Lit le fichier `data/events_historical.csv`
- Convertit les timestamps en format `timestamp`
- Agrège les données par type d'événement et fenêtre temporelle de 1 minute
- Affiche les résultats de l'agrégation

### Technologies

| Technologie | Version | Rôle |
|-------------|---------|------|
| Apache Spark | 3.x | Moteur de traitement distribué |
| PySpark | 3.x | API Python pour Spark |

### Exécution

```bash
python spark_batch.py
```

**Sortie attendue** : Tableau agrégé des événements par type et fenêtre temporelle.

---

## 4. Speed Layer – Ingestion temps réel

### Description

Le fichier **`speed_layer.py`** consomme les événements Kafka et les indexe en temps réel dans Elasticsearch.

### Fonctionnalités

- Se connecte au topic Kafka `events`
- Indexe des messages d'exemple au démarrage
- Écoute en continu les nouveaux messages
- Indexe automatiquement dans l'index Elasticsearch `lambda_stream`

### Technologies

| Technologie | Version | Rôle |
|-------------|---------|------|
| kafka-python | 2.x | Consommation Kafka |
| elasticsearch | 8.x | Client Python Elasticsearch |

### Exécution

```bash
python speed_layer.py
```

**Sortie attendue** : Messages de confirmation d'indexation dans Elasticsearch.

---

## 5. Vérification et gestion de l'index Elasticsearch

### Commandes utiles

#### Vérifier les indices existants

```bash
docker exec -it lambda-tp-elasticsearch-1 curl -X GET "localhost:9200/_cat/indices?v"
```

#### Vérifier la connexion Elasticsearch

```bash
curl http://localhost:9200
```

**Réponse attendue** :
```json
{
  "name" : "elasticsearch",
  "cluster_name" : "docker-cluster",
  "version" : { ... }
}
```

#### Vérifier le contenu de l'index

```bash
curl http://localhost:9200/lambda_stream/_count
```

**Résultat attendu** : `docs.count > 0`

---

## 6. Création du Data View dans Kibana

### Accès à Kibana

Ouvrez votre navigateur et accédez à : **http://localhost:5601**

### Étapes de configuration

1. **Naviguer vers la gestion des Data Views** :
   - Cliquez sur le menu hamburger (☰)
   - Allez dans `Stack Management` → `Data Views`

2. **Créer un nouveau Data View** :
   - Cliquez sur `Create data view`
   - **Name** : `Lambda Stream Events`
   - **Index pattern** : `lambda_stream`
   - **Timestamp field** : Sélectionnez `ts`

3. **Sauvegarder le Data View**

4. **Visualiser les données** :
   - Allez dans `Discover` (menu principal)
   - Sélectionnez le Data View `Lambda Stream Events`
   - Vous devriez voir les événements Kafka indexés en temps réel

### Visualisations possibles

- Graphiques temporels des événements
- Répartition par type d'événement
- Distribution géographique (par `country`)
- Analyse des montants (pour `purchase`)

---

## Dépannage

### Les conteneurs ne démarrent pas

```bash
# Vérifier les logs
docker-compose logs -f

# Redémarrer les services
docker-compose restart
```

### Kafka n'est pas accessible

```bash
# Vérifier que Kafka écoute sur le port 9092
docker exec -it <kafka-container-id> kafka-topics --list --bootstrap-server localhost:9092
```

### Elasticsearch refuse les connexions

```bash
# Vérifier l'état d'Elasticsearch
curl -X GET "localhost:9200/_cluster/health?pretty"
```

### Aucune donnée dans Kibana

1. Vérifiez que `producer.py` est en cours d'exécution
2. Vérifiez que `speed_layer.py` indexe les données
3. Vérifiez l'index Elasticsearch : `curl http://localhost:9200/lambda_stream/_count`
4. Rafraîchissez la plage temporelle dans Kibana (dernières 15 minutes)

---

## Architecture finale

```
┌─────────────┐
│  Producer   │ ──► Génère événements
└──────┬──────┘
       │
       ▼
┌─────────────┐
│    Kafka    │ ──► Topic: events
└──────┬──────┘
       │
       ├──────────────────┬────────────────────┐
       ▼                  ▼                    ▼
┌─────────────┐   ┌──────────────┐   ┌──────────────┐
│ Speed Layer │   │ Batch Layer  │   │ Serving Layer│
│(Temps réel) │   │(Historique)  │   │  (Kibana)    │
└──────┬──────┘   └──────┬───────┘   └──────────────┘
       │                 │
       ▼                 ▼
┌─────────────────────────────┐
│      Elasticsearch          │
└─────────────────────────────┘
```

---

## Auteurs

**Travaux Pratiques** - Architecture Lambda

---

## Licence

Ce projet est fourni à des fins éducatives.
