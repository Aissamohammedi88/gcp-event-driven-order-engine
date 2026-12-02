# Architecture du système

Ce document décit les choix de conception, le comportement exact du traitement et les justifications techniques. Il est pensé pour un public technique (revue d'architecture, présentation partenaire Google Cloud).

## 1. Objectif et principes

Le système traite en continu les commandes d'un site e-commerce : valider le paiement, réserver le stock, produire la facture, journaliser — sans perdre, dupliquer ni corrompre une commande, même en cas de crash, de redéploiement ou de livraison multiple du même message.

Quatre principes gouvernent toute la conception :

1. **Déterminisme** : un événement donné produit toujours le même verdict et la même facture, quel que soit le moment, l'instance ou le nombre de tentatives.
2. **Idempotence** : chaque effet de bord est gardé par un état stocké, jamais par une supposition sur le réseau.
3. **Séparation rejet métier / erreur technique** : un refus de paiement est un résultat *valide et définitif* ; une coupure réseau est *transitoire*. Ils n'ont pas le même routage Pub/Sub.
4. **Moindre privilège et observabilité par conception** : identité dédiée, journaux structurés par champ métier.

## 2. Composants

| Composant | Technologie | Rôle |
|---|---|---|
| `orders-worker-pool` | Cloud Run **Worker Pool** | Consommateur continu — N instances × 8 threads, sans URL publique, CPU alloué en permanence |
| `orders-events` / `orders-events-sub` | Pub/Sub | Sujet des commandes + abonnement **pull** (streaming), rejeu exponentiel 10 s → 10 min |
| `orders-events-dlq` (+ abonnement d'inspection) | Pub/Sub | File de morts : messages en échec définitif après 5 tentatives |
| Base `ecommerce` | Firestore (natif) | Collection `orders` (état des commandes), collection `products` (catalogue + stock) |
| Bucket `<projet>-invoices` | Cloud Storage | Factures PDF, purge automatique après rétention |
| `orders-worker` | Artifact Registry + Cloud Build | Image Docker immuable, étiquetée par horodatage UTC |
| `orders-worker-sa` | IAM | Compte de service du worker — moindre privilège (voir § 11) |

## 3. Flux de traitement d'un message

```mermaid
sequenceDiagram
    autonumber
    participant P as Pub/Sub
    participant W as Worker (instance du pool)
    participant F as Firestore
    participant S as Cloud Storage

    P->>W: order.created (streaming pull)
    W->>W: Analyse du schéma — erreur PERMANENTE → nack (DLQ après 5 tentatives)
    W->>F: Transaction « claim » : statut PROCESSING
    alt Commande déjà COMPLETED / REJECTED (rejeu)
        W-->>P: ack — aucun effet (idempotence)
    else Nouveau traitement
        W->>W: Validation du paiement (fonction pure)
        alt Paiement refusé (décision définitive)
            W->>F: statut REJECTED + code motif
            W-->>P: ack
        else Paiement accepté
            W->>F: Transaction de réservation de stock (tout-ou-rien)
            alt Stock insuffisant / produit inconnu / prix divergent
                W->>F: statut REJECTED + code motif
                W-->>P: ack
            else Stock réservé
                W->>W: Génération de la facture PDF (déterministe)
                W->>S: Dépôt de la facture
                W->>F: statut COMPLETED + chemin de la facture
                W-->>P: ack
            end
        end
    end
```

Un point clé : **l'acquittement arrive en dernier**. Le message reste « en vol » (et rejouable) pendant toute la durée du traitement — c'est le mécanisme de durabilité du pipeline.

## 4. Schéma de l'événement `order.created`

```json
{
  "event_id": "evt-0192f7c4a1b3",
  "event_type": "order.created",
  "event_time": "2026-12-02T10:15:30.123Z",
  "order": {
    "order_id": "ORD-DEMO-1202T101530-0001",
    "customer_id": "CUS-000458",
    "currency": "EUR",
    "total_cents": 52280,
    "items": [
      {"product_id": "SKU-CASQUE-01", "quantity": 1, "unit_price_cents": 24990},
      {"product_id": "SKU-CLAVIER-01", "quantity": 2, "unit_price_cents": 12900}
    ],
    "payment": {
      "method": "card",
      "card_number": "4242424242424242",
      "card_expiry": "12/28",
      "card_holder": "Marie Martin"
    }
  }
}
```

Règles d'analyse (`worker/app/events.py`) — toutes les violations sont **permanentes** :

- enveloppe : `event_id` non vide, `event_type` = `order.created` exactement, `event_time` RFC 3339 ;
- commande : `order_id` au format `ORD-…` (traceable), `currency` ISO 4217, montants en **centimes entiers** (pas de flottants : arithmétique exacte) ;
- lignes : liste non vide, quantité ≥ 1, prix ≥ 0 ;
- paiement : méthode `card`, `card_expiry` au format `MM/AA`.

Le numéro de carte est un numéro **de test** (le scénario e-commerce réel recevrait un jeton du PSP ; la validation illustrée ici — Luhn, expiration, refus déterministes — est la même). La date de validité est comparée à `event_time`, jamais à l'horloge du worker.

## 5. Modèle de données Firestore

### Collection `products` (amorcée par `tools/seed_inventory.py`)

```json
{
  "name": "Casque audio sans fil à réduction de bruit",
  "unit_price_cents": 24990,
  "stock": 40
}
```

### Collection `orders` (une entrée par commande, l'état est la source de vérité)

```json
{
  "status": "COMPLETED",
  "order_id": "ORD-DEMO-1202T101530-0001",
  "event_id": "evt-0192f7c4a1b3",
  "customer_id": "CUS-000458",
  "currency": "EUR",
  "total_cents": 52280,
  "items_count": 3,
  "stock_applied": true,
  "invoice_path": "gs://mon-projet-invoices/invoices/2026/12/02/INV-ORD-DEMO-1202T101530-0001.pdf",
  "invoice_number": "INV-ORD-DEMO-1202T101530-0001",
  "reason_code": null,
  "reason_detail": null,
  "last_message_id": "528401934123456",
  "last_delivery_attempt": 1,
  "updated_at": "<horodatage serveur Firestore>"
}
```

`stock_applied` est le **drapeau d'idempotence du décrément de stock** : écrit dans la même transaction que les décréments produits, il rend le rejeu inoffensif. Les horodatages serveur servent uniquement à l'observabilité — aucune décision métier ne dépend d'eux.

## 6. Machine à états de la commande

```mermaid
stateDiagram-v2
    [*] --> PROCESSING: claim (transaction Firestore)
    PROCESSING --> COMPLETED: facture déposée + statut écrit
    PROCESSING --> REJECTED: refus métier définitif (paiement, stock, catalogue)
    COMPLETED --> [*]
    REJECTED --> [*]
```

Les états sont **terminaux** pour un identifiant de commande : un événement rejoué sur une commande `COMPLETED` ou `REJECTED` est acquitté immédiatement sans aucun traitement (étape « claim »). Un crash en plein traitement laisse la commande en `PROCESSING` : le rejeu reprend depuis l'état réellement stocké (voir § 9).

## 7. Déterminisme

| Règle | Implémentation |
|---|---|
| Aucune horloge dans les décisions | `payment.py` compare l'expiration à `event_time` ; la date de la facture vient de l'événement |
| Aucun aléatoire | Le refus d'une carte « de test » (type `4000…0002`) est déterministe, comme chez un PSP |
| Fonctions métier pures | `validate_payment` et `build_invoice_pdf` ne font aucune E/S : testables et rejouables à l'identique |
| Facture invariante | ReportLab en mode `invariant=1` (métadonnées figées) : **mêmes octets** pour un même événement — prouvé par test (`test_generation_deterministe`) |
| Montants entiers | Tout en centimes ; formatage « 1 234,56 € » écrit à la main, indépendant de la locale |

Conséquence opérationnelle : rejouer la même salve d'événements (`--run` identique du simulateur) donne exactement le même état final — démonstration à l'appui dans le README (§ 6, étape 4).

## 8. Matrice des erreurs et routage ack/nack

| Catégorie | Exemples | Nature | Décision Pub/Sub | Destination finale |
|---|---|---|---|---|
| Schéma invalide | JSON malformé, champ manquant, `event_type` inconnu | permanente | `nack` | rejeu ×5 → **DLQ** |
| Rejet paiement | Luhn invalide, carte expirée, carte refusée, devise, total incohérent, hors plage | permanente (métier) | `ack` | statut `REJECTED` + motif |
| Rejet catalogue/stock | produit inconnu, prix divergent, stock insuffisant | permanente (métier) | `ack` | statut `REJECTED` + motif |
| Doublon déjà traité | rejeu d'une commande `COMPLETED`/`REJECTED` | — | `ack` | aucun effet (idempotence) |
| Erreur technique | Firestore indisponible, GCS en quota, réseau, exception inattendue | transitoire | `nack` | rejeu avec backoff ; si persistante → **DLQ** |

Le principe : on ne rejoue jamais ce qui ne peut pas réussir différemment (un événement malformé le restera toujours), et on ne rejette jamais définitivement ce qui peut réussir plus tard (une indisponibilité passe).

## 9. Idempotence et reprise sur incident

Le pipeline est volontairement séquencé pour qu'un crash à **n'importe quelle** étape soit récupérable par simple rejeu :

| Crash à cette étape | État à la reprise | Comportement |
|---|---|---|
| Avant le claim | aucune écriture | traitement complet |
| Après le claim, avant le stock | `PROCESSING`, `stock_applied=false` | paiement revalidé (idempotent), stock appliqué, facture, complétion |
| Après le stock, avant la facture | `PROCESSING`, `stock_applied=true` | **stock non réappliqué** (drapeau), facture, complétion |
| Après la facture, avant la complétion | facture déjà déposée | re-dépôt **par-dessus un fichier identique** (PDF déterministe), complétion |
| Après la complétion | `COMPLETED` | `ack` immédiat, aucun effet |

La survente est impossible : les décréments de toutes les lignes et le drapeau `stock_applied` sont écrits dans une **unique transaction Firestore** ; deux commandes concurrentes sur le même produit sont sérialisées par Firestore, chacune relit le stock réellement courant.

## 10. File de morts (DLQ)

- Configuration : `dead_letter_policy` sur l'abonnement — 5 tentatives maximum, puis Pub/Sub route le message vers `orders-events-dlq` (le service agent Pub/Sub reçoit le droit de publication sur ce sujet, géré par Terraform).
- Contenu typique : charges malformées (poison) et erreurs techniques persistantes.
- Inspection : `tools/status.py --dlq` (aperçu **sans acquittement**), console Pub/Sub, ou `gcloud pubsub subscriptions pull orders-events-dlq-sub --limit=5`.
- Traitement ultérieur possible : un worker de rattrapage, une alerte Monitoring sur `subscription/num_undelivered_messages` de la DLQ, ou un export vers BigQuery pour analyse.

## 11. Sécurité et IAM

| Identité | Permissions | Cible |
|---|---|---|
| `orders-worker-sa` (exécution) | `roles/pubsub.subscriber` | abonnement `orders-events-sub` **uniquement** |
| | `roles/datastore.user` | projet (granularité maximale Firestore) |
| | `roles/storage.objectCreator` | bucket `<projet>-invoices` **uniquement** |
| Service agent Pub/Sub | `roles/pubsub.publisher` | sujet DLQ (routage des messages morts) |

Mesures associées : conteneur **non-root** (uid 10001), Worker Pool **sans URL publique**, aucun secret dans le code ou l'image (la configuration vient des variables d'environnement), bucket avec accès uniforme et `public_access_prevention=enforced`, API activées par Terraform uniquement.

## 12. Scalabilité et dimensionnement

- **Débit du pool** = `instances × WORKER_CONCURRENCY` (défaut 2 × 8 = 16 traitements parallèles).
- **Backpressure** : le `FlowControl` du streaming pull plafonne les messages non acquittés (`concurrency × 4` par instance). Pub/Sub retient la file : le worker ne s'engloutit jamais, et les instances qui se libèrent reçoivent en priorité.
- **Répartition de charge** : chaque instance détient son flux pull ; Pub/Sub distribue naturellement aux instances disponibles — pas d'équilibrage à écrire.
- **Modes de scaling** (variable `worker_scaling_mode`) :
  - `MANUAL` (défaut) — nombre d'instances fixe : prédictible, adapté à un flux régulier ; c'est aussi le mode le plus simple à présenter (« déterministe » jusqu'au dimensionnement) ;
  - `AUTOMATIC` — bornes `worker_min_instances`/`worker_max_instances` pour absorber les pics sans surdimensionner le plancher ;
  - pilotage par le **volume de la file** : [tutoriel officiel d'autoscaling Pub/Sub → Worker Pools](https://docs.cloud.google.com/run/docs/tutorials/autoscale-workerpools-pubsub).
- **Arrêt gracieux** : à SIGTERM (scale-down, redéploiement), l'instance cesse d'admettre des messages, laisse son pool de threads se vider (délai configurable), acquitte puis ferme le flux ; les messages non terminés sont automatiquement rejoués sur d'autres instances — sans perte ni double-traitement (§ 9).

## 13. Réutiliser le pattern pour les autres cas d'usage

L'ossature (Worker Pool + streaming pull + idempotence + DLQ + Terraform) est directement transposable :

| Cas d'usage | Ce qui change | Ce qui reste |
|---|---|---|
| **Kafka** (au lieu de Pub/Sub) | le connecteur consommateur (confluent-kafka) | pool de threads, idempotence, matrice ack/commit |
| **Worker Temporal / orchestration** | le worker interroge une file de tâches Temporal ; voir [Temporal Serverless Workers sur Cloud Run](https://cloud.google.com/blog/products/serverless/temporal-serverless-workers-on-cloud-run-worker-pools) | sondes, drain, dimensionnement, IaC |
| **CDC / synchronisation ETL** | la source (écouteur Firestore ou Debezium) ; la cible (Elasticsearch, HubSpot) | idempotence par clé de changement, DLQ des erreurs de mapping |
| **IoT / capteurs** | le sujet devient le flux de télémétrie (éventuellement via un pont MQTT) | validation de schéma → DLQ pour les messages malformés, alertes sur seuils |
| **Surveillance d'API / scraping** | un planificateur (Cloud Scheduler → Pub/Sub tick) alimente le sujet de travail | répartition entre instances, backpressure, reprise |

## 14. Observabilité

- **Journaux structurés JSON** (`worker/app/logging_setup.py`) : chaque événement métier est une ligne JSON (`severity`, `message`, `order_id`, `event_id`, `message_id`, `delivery_attempt`, `reason_code`, `processing_ms`…). Requêtes Cloud Logging du type : `jsonPayload.order_id="ORD-…"` ou `jsonPayload.reason_code="INSUFFICIENT_STOCK"`.
- **Événements clés journalisés** : `worker_ready`, `subscriber_started`, `order_completed`, `order_payment_rejected`, `order_stock_rejected`, `event_schema_invalid`, `order_already_completed` (idempotence observée), `worker_drain_started`/`worker_stopped` (arrêt gracieux observé).
- **Sondes** : `/startupz` (prêt = flux ouvert + Firestore joignable) et `/healthz` (503 pendant le drain) — configurées dans `terraform/worker_pool.tf`.
- **Supervision suggérée** (Cloud Monitoring) : `subscription/num_undelivered_messages` (retard de file), `subscription/num_outstanding_messages` (saturation worker), volume de la DLQ, nombre d'instances du pool.
