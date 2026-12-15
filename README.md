# PayTanja : détection de fraude en temps réel

Mini-projet du module Clusters Big Data, Master Sécurité IT et Big Data, FST Tanger.
Auteure : BOUKAB Fatima Zahra (travail individuel). Décembre 2026.

PayTanja est une application de paiement fictive. Le projet détecte les paiements suspects au moment où ils se
produisent, conserve un historique fiable pour l'audit et produit chaque jour des indicateurs pour le service des
risques. **Toutes les données sont générées**, aucune donnée réelle n'est utilisée.

## 1. Résumé

| Exigence du sujet | Réalisé | Preuve |
|---|---|---|
| Ingestion Kafka fiable (6 partitions, réplication 3, clé `carte_id`, `acks=all`, idempotence) | Oui | section 5.1 |
| 2 règles obligatoires en streaming (event time, watermark) et alertes dans le topic `alertes` | Oui | sections 5.2 et 6 |
| Table Cassandra des 20 dernières transactions d'une carte | Oui | section 5.3 |
| Historique Iceberg Bronze sans doublon après redémarrage (checkpoint, `foreachBatch`, `MERGE`) | Oui, vérifié par un test de crash | section 7.1 |
| DAG Airflow Bronze, Silver, Gold avec contrôle qualité bloquant, idempotent | Oui | section 5.5 |
| Précision et rappel de chaque règle sur Silver, avec analyse critique | Oui | sections 7.3 et 8 |
| Bonus | 4 réalisés : commerçant à risque, tableau de bord, pseudonymisation avec note loi 09-08, score MLlib | section 10 |

Chiffres clés mesurés : latence des alertes moyenne de 2,5 s (95 % sous 4 s, 0,7 à 1,9 % au-dessus de 5 s selon la règle),
reprise après un crash de Spark sans perte ni doublon (10 384 transactions dans Kafka et dans Bronze), règle
« montant anormal » avec 100 % de précision et 87,6 % de rappel, règle « rafale » avec 100 % de rappel par rafale
mais 42,7 % de précision par alerte.

## 2. Architecture

![Architecture de PayTanja](docs/architecture.svg)

| Composant | Rôle | Version |
|---|---|---|
| Générateur Python (`producer/`) | transactions simulées, injection de fraudes étiquetées, pseudonymisation | Python 3.12, confluent-kafka |
| Apache Kafka | transport des transactions et des alertes, 3 brokers en mode KRaft | 3.9.0 |
| Spark Structured Streaming | règles de détection, écriture Cassandra et Bronze, une seule application de 4 requêtes | Spark 4.1.2 |
| Apache Cassandra | service : 20 dernières transactions d'une carte | 5.0, 1 nœud |
| Apache Iceberg | lakehouse Bronze, Silver, Gold (catalogue Hadoop) | 1.12.0 |
| Apache Airflow | batch quotidien avec contrôle qualité, mode `standalone` | 3.2.1 |
| Streamlit | tableau de bord temps réel (bonus) | dernière version pip |

Le sujet cite Spark 4.1 associé à Iceberg 1.12 ; l'ensemble tourne dans Docker Compose, un conteneur par service.

## 3. Installation en une commande

**Prérequis** : Windows avec WSL 2 (Ubuntu) et Docker Desktop intégré à WSL, Git. Testé sur une machine de 16 Go de RAM
avec WSL limité à 10 Go (fichier `%USERPROFILE%\.wslconfig` : `memory=10GB`). Sur 8 Go, ne pas lancer Airflow et le
tableau de bord en même temps que le pipeline.

```bash
git clone https://github.com/FatimaZahraBoukab/PayTanja-fraud-detection.git
cd PayTanja-fraud-detection
./scripts/demarrer.sh            # option : --avec-airflow
```

Le script génère la clé de pseudonymisation (`.env`), construit les images, démarre Kafka et Cassandra, crée les topics
et le schéma Cassandra, installe les dépendances Python de Spark, puis lance le pipeline avec son superviseur et le
tableau de bord. La première exécution télécharge plusieurs images et prend plusieurs minutes.

**Utilisation**

```bash
./scripts/prod.sh producteur.py --duree 60          # produit 60 s de transactions (20 tx/s)
./scripts/prod.sh test_rafale.py CTEST 7            # injecte une rafale de 7 transactions
./scripts/prod.sh test_montant.py C0001 50000       # injecte un montant anormal
./scripts/prod.sh test_marchand.py C0001 M097       # transaction chez un commerçant surveillé
./scripts/sql.sh "SELECT count(*) FROM lake.bronze.transactions"   # requête SQL sur Iceberg
./scripts/arreter.sh                                # arrêt de tous les services (données conservées)
./scripts/reset.sh                                  # remise à zéro complète (destructif)
```

| Interface | Adresse |
|---|---|
| Tableau de bord | http://localhost:8501 |
| Spark UI (streaming) | http://localhost:4040 |
| Airflow | http://localhost:8080 (utilisateur `admin`, mot de passe : `docker exec airflow cat /opt/airflow/simple_auth_manager_passwords.json.generated`) |

Démonstration de la reprise : lancer le producteur, exécuter `docker kill spark` au bout de 25 s, relancer
`docker compose --profile spark up -d spark` puis `docker exec -d spark bash /app/run_pipeline.sh`, et comparer le
topic et Bronze avec `streaming/verif_perte.py` (section 7.1).

## 4. Structure du dépôt

```
producer/    générateur (producteur.py), pseudonymisation (pseudo.py), scripts d'injection, Dockerfile
streaming/   10_pipeline.py (application Spark finale), run_pipeline.sh (superviseur), verif_perte.py, etapes/ (étapes intermédiaires)
batch/       bronze_to_silver.py, controle_qualite.py, silver_to_gold.py, evaluation.py, ml_score.py
airflow/     Dockerfile et dags/paytanja_batch.py
dashboard/   app.py (Streamlit)
sql/         cassandra_schema.cql
scripts/     demarrer.sh, arreter.sh, reset.sh, prod.sh, sql.sh, init_ref.sh, evaluer.sh
docs/        architecture.svg, evaluation_base.txt, ml_score.txt, conformite_loi_09-08.md
```

## 5. Choix techniques justifiés

### 5.1 Kafka

| Choix | Valeur | Justification |
|---|---|---|
| Brokers | 3, mode KRaft | un quorum de contrôleurs tolère la perte d'un nœud, et l'absence de ZooKeeper économise de la mémoire |
| Partitions de `transactions` | 6 | parallélisme de lecture pour Spark (4 threads) et répartition équilibrée des leaders (2 par broker) |
| Clé des messages | `carte_id` (pseudonyme) | toutes les transactions d'une carte vont dans la même partition, donc l'ordre est conservé, ce qui est indispensable à la règle « rafale » |
| Réplication | 3, `min.insync.replicas=2` | la perte d'un broker n'entraîne ni perte de message ni blocage de l'écriture |
| Producteur | `acks=all`, idempotence | un message n'est confirmé que s'il est sur 2 réplicas, et un réessai ne crée pas de doublon |
| Topic `alertes` | 3 partitions, réplication 3 | le volume d'alertes est bien inférieur à celui des transactions |

Le producteur affiche le nombre de messages non livrés et échoue s'il n'est pas nul (`non livrées=0`).

### 5.2 Spark Structured Streaming

- **Micro-batch de 2 s** pour les règles et Cassandra, de **10 s** pour Bronze afin de limiter le nombre de petits fichiers.
- **Event time** : les règles raisonnent sur l'heure inscrite dans la transaction, pas sur l'heure d'arrivée.
- **Fenêtre glissante de 1 minute, pas de 10 s** pour la rafale : une fenêtre fixe pourrait manquer une rafale à cheval
  sur deux minutes.
- **Watermark de 30 s** : compromis entre tolérance au retard et mémoire d'état. Une transaction qui arrive avec plus de
  30 s de retard n'est plus comptée par la règle rafale (elle reste enregistrée dans Bronze).
- **Mode `update` et `foreachBatch`** : une même transaction appartient à 6 fenêtres, on ne publie donc qu'une alerte par `tx_id`.
- **Jointure flux-table statique** (règle montant) : chaque transaction est complétée par la moyenne de sa carte, lue dans
  la table Gold. Cette table est **relue à chaque micro-batch** dans `foreachBatch` (option proposée par le sujet), donc le
  traitement n'a pas à être relancé après le batch de nuit. Si la table n'existe pas encore (premier jour), aucune alerte
  « montant » n'est émise. Le délai exact de prise en compte d'une nouvelle version (cache de métadonnées du catalogue)
  n'a pas été mesuré.
- **Sémantique de livraison** : « au moins une fois » vers Kafka, mais les destinations sont idempotentes
  (`MERGE` dans Bronze, *upsert* dans Cassandra), donc le résultat final n'a pas de doublon.

### 5.3 Cassandra

```sql
PRIMARY KEY ((carte_id), event_time, tx_id)
WITH CLUSTERING ORDER BY (event_time DESC, tx_id ASC) AND default_time_to_live = 86400;
```

- La table est modélisée à partir de la requête « 20 dernières transactions de la carte X » : `carte_id` est la clé de
  partition (une lecture vise une seule partition) et `event_time DESC` trie les lignes de la plus récente à la plus ancienne,
  donc `LIMIT 20` suffit.
- `tx_id` dans la clé de clustering évite d'écraser deux transactions simultanées, et rend l'écriture idempotente.
- Le TTL de 24 h borne la taille des partitions, puisque seules les dernières transactions sont lues.
- **Démonstration** : un seul nœud, keyspace `{'dc_tanger': 1}`, pour tenir dans la mémoire disponible.
- **Production** : réplication 3 (3 nœuds sur des racks distincts), écritures et lectures en `LOCAL_QUORUM`, ce qui vérifie
  R + W > RF (une lecture voit toujours la dernière écriture) et tolère la perte d'un réplica. Le tableau de bord peut lire
  en `LOCAL_ONE`, car il ne sert qu'à l'affichage.
- Écriture depuis Spark par le driver Python Cassandra : je n'ai pas trouvé de version du connecteur Spark-Cassandra annoncée pour Spark 4.1.

### 5.4 Iceberg : Bronze, Silver, Gold

- **Bronze** : `MERGE INTO ... WHEN NOT MATCHED THEN INSERT` sur `tx_id`, avec un checkpoint par requête. Une transaction
  déjà présente n'est pas réinsérée, même si un micro-batch est rejoué après un crash.
- Tables partitionnées par jour (`days(event_time)`). Chaque micro-batch crée un snapshot : après 2 193 lignes nous
  avions 9 snapshots et 8 fichiers. En production, on planifierait une compaction (`rewrite_data_files`).
- **Silver** : transactions nettoyées (types, carte valide, montant positif, ville connue, devise MAD), sans doublon sur
  `tx_id`, plus les alertes dédoublonnées sur `(tx_id, règle)`.
- **Gold** : par jour et par ville, nombre de transactions, montant total et alertes par règle ; moyenne par carte.

### 5.5 Airflow

DAG `paytanja_batch_quotidien` : `bronze_to_silver`, puis `controle_qualite`, puis `silver_to_gold`, planifié à 2 h, avec un
paramètre `jour` (`tous` ou `AAAA-MM-JJ`).

- **Idempotence** : chaque écriture remplace uniquement les partitions concernées (`overwritePartitions`). Deux exécutions
  successives donnent le même résultat (Silver : 10 384 lignes avant et après le second passage).
- **Contrôle qualité bloquant** : 5 contrôles (Silver non vide, pas de valeur nulle, pas de doublon sur `tx_id`, montants
  positifs, taux de rejet Bronze vers Silver inférieur ou égal à 2 %). Un échec renvoie le code 1 : la tâche est en erreur
  et `silver_to_gold` n'est pas exécutée. Testé en injectant 500 lignes invalides dans Bronze.
- Airflow tourne en mode `standalone` (SQLite, un seul conteneur), adapté à une démonstration et pas à la production.

## 6. Règles de détection

| Règle | Définition | Implémentation | Statut |
|---|---|---|---|
| Montant anormal | montant supérieur à 10 fois la moyenne de la carte | jointure avec la table Gold des moyennes | obligatoire |
| Rafale | plus de 5 transactions d'une même carte en 1 minute | fenêtre glissante avec watermark | obligatoire |
| Commerçant à risque | commerçant présent dans la liste de surveillance (5 commerçants) | semi-jointure avec une table Iceberg | bonus |

Le score vaut 1,0 quand une règle se déclenche. Le champ `fraude_injectee` sert **uniquement** à l'évaluation : aucune règle
ne le lit. Le générateur produit 20 transactions par seconde, 500 cartes, 6 villes et 100 commerçants.

## 7. Résultats

Protocole : jour 0 (6 485 transactions) pour calculer le Gold, puis jour 1 (7 860 transactions) pendant lequel les règles
utilisent les moyennes du jour 0, comme en production. Mesures sur Silver avec la vérité terrain `fraude_injectee`
(`docs/evaluation_base.txt`).

### 7.1 Fiabilité

| Test | Résultat |
|---|---|
| Crash de Spark (`docker kill`) pendant l'envoi, puis redémarrage | Kafka : 10 384 transactions distinctes. Bronze : 10 384 lignes, 10 384 `tx_id` distincts. **0 perte, 0 doublon** |
| Second passage du DAG | Silver identique (10 384 lignes) |
| Pseudonymisation | 0 numéro de carte réel sur 300 messages Kafka échantillonnés, 300 pseudonymes |

Un bug connu de Spark 4.1.2 (SPARK-57438, connecteur Kafka) fait planter une requête au premier micro-batch rejoué après un
crash. Les données ne sont pas touchées, mais le job s'arrête. Contournement : `streaming/run_pipeline.sh` relance le
pipeline à partir des checkpoints (2 relances observées, puis fonctionnement stable).

### 7.2 Latence (objectif : alerte en moins de 5 s)

| Règle | Alertes | Moyenne | 95e percentile | Maximum | Au-dessus de 5 s |
|---|---|---|---|---|---|
| Rafale | 712 | 2,48 s | 3,85 s | 10,97 s | 0,7 % |
| Montant anormal | 106 | 2,53 s | 4,00 s | 10,24 s | 1,9 % |

L'objectif est tenu en moyenne et pour plus de 98 % des alertes, mais pas pour toutes.

### 7.3 Précision et rappel

| Règle | Vérité terrain | Alertes | Précision | Rappel |
|---|---|---|---|---|
| Montant anormal (×10) | 121 fraudes | 106 | 100 % | 87,6 % |
| Rafale (> 5 en 1 min) | 107 rafales injectées | 712 | 42,7 % (304 alertes justes) | 100 % (107 sur 107) |

Définitions : précision = alertes justes ÷ alertes ; rappel = fraudes détectées ÷ fraudes injectées. Pour la rafale, le
rappel est calculé **par rafale** (au moins une alerte pendant la rafale) car chaque rafale compte 6 à 8 transactions
étiquetées, et la précision **par alerte**.

### 7.4 Sensibilité de la règle « montant anormal » (rejouée sur les données de test)

| Référence | Seuil ×5 | Seuil ×10 | Seuil ×15 |
|---|---|---|---|
| Moyenne (déployée) | rappel 100 % | rappel 87,6 % | rappel 54,5 % |
| Moyenne hors fraudes (oracle, utilise l'étiquette) | rappel 100 % | rappel 100 % | rappel 66,9 % |
| Médiane | rappel 100 % | rappel 100 % | rappel 67,8 % |

La précision reste à 100 % dans tous les cas. 76 cartes sur 500 (15,2 %) avaient déjà une fraude « montant » dans leur
historique de référence, ce qui gonfle leur moyenne.

### 7.5 Score appris avec MLlib (bonus)

Forêt aléatoire (80 arbres, profondeur 6) entraînée sur la période de référence (6 485 transactions) et testée sur 10 503
transactions de la période suivante (`docs/ml_score.txt`). Caractéristiques : montant, ratio au montant médian de la carte,
nombre de transactions de la carte dans les 60 dernières secondes, commerçant surveillé.

| Mesure | Résultat |
|---|---|
| AUC-ROC / AUC-PR | 0,913 / 0,629 |
| Seuil 0,3 | précision 62,7 %, rappel 77,4 % |
| Seuil 0,5 | précision 66,9 %, rappel 67,2 % |
| Seuil 0,7 | précision 75,6 %, rappel 12,8 % |
| Règles (toute alerte sur la transaction) | précision 27,1 %, rappel 23,5 % |

| Type de fraude (au niveau de la transaction) | Transactions | Rappel du modèle (seuil 0,5) | Rappel des règles |
|---|---|---|---|
| Rafale | 1 047 | 63,8 % | 13,1 % |
| Montant anormal | 147 | 100 % | 87,1 % |
| Commerçant à risque | 20 | 5,0 % | 100 % |

Importance des caractéristiques : `nb_tx_60s` 0,77, `montant` 0,12, `ratio` 0,10, `marchand_surveille` 0,00.

## 8. Analyse critique

1. **Montant anormal** : précision parfaite, rappel de 87,6 %. Les fraudes manquées viennent de la moyenne de référence,
   polluée par les fraudes passées (15,2 % des cartes).
2. La médiane, insensible aux valeurs extrêmes et calculable sans l'étiquette, atteint 100 % de rappel au même seuil : c'est
   l'amélioration à retenir pour une version suivante.
3. La précision de 100 % est un effet du générateur : les montants normaux ne dépassent jamais 5 fois la moyenne. Sur des
   données réelles elle serait plus basse, et le seuil devrait être calibré.
4. **Rafale** : le rappel est de 100 % par rafale, mais la précision n'est que de 42,7 %. Une rafale génère en moyenne
   2,84 alertes justes, probablement une par micro-batch où une nouvelle transaction de la rafale fait franchir le seuil.
5. Le seuil de 5 est proche du rythme naturel (en moyenne 2,4 transactions par carte et par minute). Selon une loi de
   Poisson, environ 3,6 % des cartes le dépasseraient par hasard chaque minute : c'est la cause probable des 408 alertes
   non rattachées à une rafale injectée. Hypothèse cohérente avec l'ordre de grandeur, non vérifiée directement.
6. **Latence** : moyenne de 2,5 s, mais 0,7 à 1,9 % des alertes dépassent 5 s (maximum 11 s) : 4 requêtes se partagent 4 threads
   et le micro-batch dure 2 s. Quelques centaines de millisecondes demanderaient Flink ou le mode temps réel de Spark.
7. **MLlib** : le modèle (AUC 0,913) détecte mieux la rafale que les règles transaction par transaction (63,8 % contre
   13,1 %), mais la comparaison est favorable au modèle, car les règles n'alertent qu'une transaction par rafale.
8. Le modèle ne détecte presque pas les fraudes « commerçant » (5 %) : ce type est absent de ses données d'entraînement.
   Un modèle appris ne remplace donc pas une règle métier sur un cas nouveau.
9. **Validité** : les données sont synthétiques et l'étiquette vient du générateur, donc les résultats sont optimistes. Une
   seule expérience a été menée, sans intervalle de confiance.
10. **Robustesse** : le bug SPARK-57438 est contourné et non corrigé ; une version de Spark qui le corrige serait à adopter
    dès sa publication.

## 9. Limites et ce qui ne marche pas

- Spark 4.1.2 : bug SPARK-57438 (voir 7.1), contourné par une relance automatique.
- La règle « rafale » émet plusieurs alertes par rafale et produit des fausses alertes par coïncidence (7.3).
- 0,7 à 1,9 % des alertes dépassent 5 s selon la règle.
- Écriture Cassandra par le driver Python avec `collect()` des micro-batchs : limité à quelques centaines de
  transactions par seconde, au-delà il faudrait un connecteur ou une écriture par partition.
- Airflow en mode `standalone` avec SQLite ; Cassandra sur un seul nœud ; Spark en mode local (pas de cluster Spark).
- La compaction Iceberg n'est pas planifiée.
- Les mesures reposent sur une expérience unique de deux périodes courtes. Le script d'installation en une commande a été
  vérifié sur la machine de développement ; une installation depuis zéro sur une autre machine n'a pas été testée.

## 10. Bonus

| Bonus | État | Détail |
|---|---|---|
| Règle « commerçant à risque » (+1) | Réalisé | liste de surveillance dans Iceberg, relue à chaque batch ; rappel de 100 % sur 20 fraudes injectées. La précision est triviale ici : la liste est exacte et ces commerçants n'apparaissent que dans les fraudes injectées. |
| Tableau de bord temps réel (+1) | Réalisé | Streamlit : alertes en direct (compteurs par règle, latence), 20 dernières transactions d'une carte |
| Pseudonymisation de `carte_id` et note de conformité loi 09-08 (+1) | Réalisé | HMAC-SHA256 avec une clé secrète, appliqué avant l'envoi dans Kafka ; note dans `docs/conformite_loi_09-08.md` |
| Score appris avec Spark MLlib (+1) | Réalisé | section 7.5 |
| Règle « voyage impossible » | Non réalisé | |
| Règle en Flink SQL avec mesure de latence | Non réalisé | |

## 11. Conformité à la loi 09-08

Le numéro de carte est pseudonymisé dès l'ingestion : le numéro réel ne traverse ni Kafka, ni Spark, ni Cassandra, ni
Iceberg. Seul le détenteur de la clé peut ré-identifier une carte (démonstration avec `pseudo.py --retrouver`). La
pseudonymisation n'est pas une anonymisation : les données restent personnelles tant que la clé existe. La note
[`docs/conformite_loi_09-08.md`](docs/conformite_loi_09-08.md) détaille le rattachement aux obligations (finalité,
proportionnalité, durée de conservation, sécurité, droits des personnes, notification à la CNDP). Elle n'est pas un avis
juridique.

## 12. Usage d'assistants IA

J'ai utilisé l'assistant Claude (Anthropic) tout au long du projet : explication des notions, proposition du code
(producteur, jobs Spark, DAG Airflow, scripts, tableau de bord) et aide au diagnostic des erreurs. J'ai exécuté chaque
commande moi-même sur ma machine et vérifié les résultats ; les chiffres de ce document proviennent de mes exécutions
(fichiers de `docs/`). Le bug SPARK-57438 et les références à la loi 09-08 ont été vérifiés dans des sources publiques.

## 13. Reproduire les mesures

Arrêter le pipeline streaming pour libérer la mémoire, puis :

```bash
./scripts/evaluer.sh "AAAA-MM-JJ HH:MM:SS"    # début (UTC) de la période de test
```

Le script actualise Silver, puis écrit `docs/evaluation.txt` (précision, rappel, sensibilité, latence) et `docs/ml_score.txt`.
