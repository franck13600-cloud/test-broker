# brokerload : bouchon d'injection de charge pour NATS et Kafka

Un seul binaire Go qui simule **N producteurs** et **M consommateurs** sur un broker
(NATS core, NATS JetStream ou Kafka) et mesure :

| Mesure | Signification |
|---|---|
| `pub/s` | messages réellement émis par seconde |
| `ack/s` + **latence ack** | délai entre l'instant d'envoi *prévu* et l'acquittement du broker (Kafka `acks`, JetStream PubAck, PING/PONG pour NATS core) |
| `recv/s` + **latence e2e** | délai entre l'instant d'envoi prévu et la réception par un consommateur |
| manquants | messages acquittés mais jamais reçus (pertes, ou consommateurs trop lents) |

Les percentiles (p50, p90, p99, p99.9, max) sont calculés avec un histogramme HDR.
Le débit est piloté en « modèle ouvert » : chaque message est horodaté à l'instant où il
*aurait dû* partir. Si le broker ralentit, le retard apparaît dans les latences au lieu
d'être masqué (biais dit *coordinated omission*).

## Build

```bash
go build -o brokerload .
```

## Brokers de test

```bash
docker compose up -d nats kafka
```

## Exemples

```bash
# NATS core : 50k msg/s, 1 KB, 8 producteurs, 60 s
./brokerload -broker nats -rate 50000 -size 1024 -producers 8 -duration 60s

# NATS JetStream (persistant), 4 consommateurs qui se partagent un consumer durable
./brokerload -broker nats -jetstream -rate 20000 -consumers 4

# NATS core en queue group (répartition au lieu du fan-out)
./brokerload -broker nats -queue workers -consumers 4

# Kafka, acks=all, zstd, 12 partitions, débit max
./brokerload -broker kafka -url kafka1:9092,kafka2:9092 -acks all -compression zstd \
  -partitions 12 -replication 3 -rate 0 -producers 16 -consumers 6

# Injection seule depuis plusieurs machines + consommation seule ailleurs
./brokerload -broker kafka -mode pub -rate 100000 -duration 10m
./brokerload -broker kafka -mode sub -consumers 6 -duration 10m -group lecteurs

# Rapport JSON (pour CI ou comparaison entre runs)
./brokerload -broker nats -duration 30s -warmup 5s -json resultat.json
```

## Options

| Option | Défaut | Rôle |
|---|---|---|
| `-broker` | `nats` | `nats` ou `kafka` |
| `-url` | `nats://127.0.0.1:4222` / `127.0.0.1:9092` | adresse(s), séparées par des virgules |
| `-mode` | `pubsub` | `pub`, `sub` ou `pubsub` |
| `-topic` | `bench.load` | sujet NATS / topic Kafka |
| `-producers` / `-consumers` | 4 / 1 | parallélisme |
| `-rate` | 10000 | débit cible **total** en msg/s (`0` = le plus vite possible) |
| `-size` | 512 | taille des messages (min 24 octets d'en-tête) |
| `-duration` | 30s | durée d'injection |
| `-warmup` | 0 | période exclue des latences |
| `-drain` | 3s | délai d'attente des derniers messages après l'arrêt des producteurs |
| `-max-inflight` | 10000 | messages non acquittés max par producteur (contre-pression) |
| `-interval` | 1s | période d'affichage |
| `-json` | | fichier du rapport final |
| `-jetstream` | false | NATS : utiliser JetStream (stream `BROKERLOAD` créé automatiquement) |
| `-queue` | | NATS core : queue group |
| `-acks` | `all` | Kafka : `0`, `1`, `all` |
| `-partitions` / `-replication` | 6 / 1 | Kafka : création du topic (réplication aussi utilisée pour le stream JetStream) |
| `-compression` | `none` | Kafka : `gzip`, `snappy`, `lz4`, `zstd` |
| `-linger` | 5ms | Kafka : regroupement côté producteur |
| `-group` | unique par run | consumer group Kafka / consumer durable JetStream |
| `-create-topic` | true | créer topic / stream s'il manque |

## Format des messages

```
"BLD1" | producerId (u32) | seq (u64) | timestamp UnixNano (i64) | padding aléatoire
```

Le padding est aléatoire pour que la compression Kafka ne fausse pas le débit.
Les messages d'un autre format sont comptés « hors format » et ne faussent pas les latences.

## Bon à savoir

- La latence e2e suppose des horloges synchronisées (NTP/PTP) si producteurs et
  consommateurs tournent sur des machines différentes.
- En `-rate 0`, le client sature jusqu'à `-max-inflight`. Les latences mesurent alors
  surtout la file d'attente côté client. Pour la capacité du broker, augmentez le débit
  par paliers et repérez où le p99 décroche.
- Si les `recv/s` restent sous les `pub/s`, la limite vient des consommateurs : ajoutez
  des `-consumers` (et des partitions côté Kafka).
- Pour des charges très élevées, lancez plusieurs instances sur plusieurs machines :
  un seul processus finit par plafonner sur le CPU ou le réseau du client.
