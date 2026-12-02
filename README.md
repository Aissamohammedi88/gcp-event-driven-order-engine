# gcp-event-driven-order-engine
Production-grade deterministic &amp; idempotent event-driven order processing engine on Google Cloud (Cloud Run Worker Pool, Pub/Sub, Firestore Native, Terraform).
# Worker Pool Cloud Run — Traitement de files d'attente e-commerce (Pub/Sub)

Système complet prêt pour la production : un [Cloud Run **Worker Pool**](https://docs.cloud.google.com/run/docs/deploy-worker-pools)
consomme en continu un sujet Pub/Sub de commandes e-commerce, valide les paiements,
réserve le stock de manière transactionnelle et génère les factures PDF —
le tout de manière **déterministe et idempotente**, avec file de morts (DLQ),
arrêt gracieux, sondes de vie et Infrastructure-as-Code Terraform à 100 %.

| | |
|---|---|
| **Cas d'usage** | Traitement de files d'attente en continu |
| **Plateforme** | Google Cloud Run **Worker Pools**, Pub/Sub, Firestore, Cloud Storage, Artifact Registry, Cloud Build |
| **Langage** | Python 3.12 (sans framework) — 12 modules, 43 tests unitaires |
| **Infrastructure** | Terraform (provider Google ≥ 8.0), déploiement en 1 commande |
| **Région par défaut** | `europe-west9` (Paris) |

> Exemple de facture produite par le worker : [`docs/exemple-facture.pdf`](docs/exemple-facture.pdf)

---

## 1. Ce que fait le système

1. Le **simulateur** (`tools/event_generator.py`) publie de vrais messages `order.created` sur le sujet Pub/Sub `orders-events`.
2. Le **Worker Pool** (`orders-worker-pool`, N instances × 8 threads) les consomme en **streaming pull** continu — pas d'URL publique, pas de requête HTTP, CPU alloué en permanence.
3. Pour chaque commande :
   - **Idempotence** : une transaction Firestore « réclame » la commande — un événement rejoué ne fait jamais deux fois le travail ;
   - **Validation du paiement** : fonction pure (Luhn, expiration, carte de test « refusée », devise, cohérence des totaux) ;
   - **Réservation de stock** : transaction Firestore en tout-ou-rien — impossible de sur-vendre ;
   - **Facture PDF** : générée de façon déterministe et déposée dans Cloud Storage ;
   - **Acquittement** (`ack`) ou **rejet** (`nack`) selon une matrice d'erreurs explicite ([ARCHITECTURE.md](ARCHITECTURE.md#8-matrice-des-erreurs-et-routage-acknack)).
4. Les messages en échec définitif finissent dans la **file de morts** `orders-events-dlq` après 5 tentatives.

## 2. Pourquoi un Worker Pool (et non un service Cloud Run)

Un worker qui écoute en continu n'est **pas** un service HTTP : aucune requête n'arrive jamais,
il n'y a donc rien à mettre à l'échelle « à la requête ».

| | Service Cloud Run | **Worker Pool Cloud Run** |
|---|---|---|
| URL publique | oui | **non** (aucune surface d'attaque) |
| CPU hors requête | throttlé (sauf option) | **alloué en permanence** |
| Facturation | à la requête ou à l'instance | **à l'instance** (adaptée au 24/7) |
| Cible naturelle | APIs, sites | **consommateurs Pub/Sub, workers d'orchestration, CDC, IoT…** |

Le Worker Pool se dimensionne en mode **MANUAL** (déterministe) ou **AUTOMATIC** (bornes min/max),
et peut être piloté par le volume de la file Pub/Sub.

## 3. Architecture

```mermaid
flowchart LR
    GEN["Simulateur<br/>tools/event_generator.py"]

    subgraph GCP["Projet Google Cloud — 100 % Terraform"]
        TOPIC["Pub/Sub<br/>orders-events"]
        SUB["Abonnement pull<br/>orders-events-sub<br/>retry 10 s → 10 min"]
        DLQ["File de morts<br/>orders-events-dlq"]
        WP["Worker Pool Cloud Run<br/>orders-worker-pool<br/>N instances × 8 threads"]
        FS[("Firestore<br/>base ecommerce<br/>orders + products")]
        GCS[("Cloud Storage<br/>factures PDF")]
    end

    GEN -- "publie order.created" --> TOPIC
    TOPIC -- "streaming pull" --> SUB
    SUB --> WP
    WP -- "claim + stock + statut (transactions)" --> FS
    WP -- "facture PDF" --> GCS
    SUB -. "échec définitif (5 tentatives)" .-> DLQ

Détail complet : ARCHITECTURE.md.
4. Prérequis

    Un projet Google Cloud avec la facturation activée.
    gcloud CLI authentifiée :

  gcloud auth login && gcloud config set project MON-PROJET

    Terraform ≥ 1.6.
    Python 3.10+ (uniquement pour les outils de démo et les tests).

5. Déploiement en une commande
./deploy.sh MON-PROJET-GCP

Le script enchaîne trois phases idempotentes :
Phase	Action
1	Terraform — active les API, crée le registre d'images, Pub/Sub + DLQ, la base Firestore ecommerce, le bucket de factures et le compte de service (moindre privilège).
2	Cloud Build — construit l'image Docker et la pousse dans Artifact Registry, étiquetée avec l'horodatage UTC (image immuable, pas de latest).
3	Terraform — crée orders-worker-pool (image fraîche, sondes, dimensionnement) puis amorce le catalogue produits.

Variables optionnelles : REGION (défaut europe-west9), IMAGE_TAG, SEED=0.
Déploiement manuel équivalent
# Phase 1 — infrastructure
terraform -chdir=terraform init
terraform -chdir=terraform apply -var="project_id=MON-PROJET" -var="region=europe-west9" -var="worker_image="

# Build de l'image
gcloud builds submit worker --project=MON-PROJET \
  --tag=europe-west9-docker.pkg.dev/MON-PROJET/orders-worker/orders-worker:$(date -u +%Y%m%dT%H%M%SZ)

# Phase 2 — Worker Pool
terraform -chdir=terraform apply \
  -var="project_id=MON-PROJET" -var="region=europe-west9" \
  -var="worker_image=europe-west9-docker.pkg.dev/MON-PROJET/orders-worker/orders-worker:20261202T101530Z"
6. Démonstration en 5 minutes
# 1. Catalogue/stock initial
python3 tools/seed_inventory.py --project MON-PROJET

# 2. Salve de trafic : 10 commandes valides + 10 scénarios d'échec
python3 tools/event_generator.py --project MON-PROJET --valid 10 --bad 10

# 3. État consolidé : statuts, motifs de rejet, factures, DLQ
python3 tools/status.py --project MON-PROJET --dlq

# 4. Idempotence : rejouez EXACTEMENT la même salve → aucun effet de bord
python3 tools/event_generator.py --project MON-PROJET --valid 10 --bad 10 --run <valeur-étape-2>

# 5. Journaux structurés
gcloud logging read 'jsonPayload.order_id!=""' --project MON-PROJET --limit 20 \
  --format='value(jsonPayload.severity, jsonPayload.order_id, jsonPayload.message)'
Scénarios couverts par le simulateur
Scénario --bad	Résultat attendu
carte_expiree	REJECTED / CARD_EXPIRED
luhn_invalide	REJECTED / CARD_NUMBER_INVALID
carte_refusee	REJECTED / CARD_DECLINED
fonds_insuffisants	REJECTED / INSUFFICIENT_FUNDS
devise_usd	REJECTED / UNSUPPORTED_CURRENCY
total_incoherent	REJECTED / TOTAL_MISMATCH
rupture_stock	REJECTED / INSUFFICIENT_STOCK
produit_inconnu	REJECTED / UNKNOWN_PRODUCT
prix_incoherent	REJECTED / PRICING_MISMATCH
json_malforme	nack × 5 → file de morts

Commandes valides : statut COMPLETED, facture PDF dans le bucket, stock décrémenté.
7. Configuration
Variable Terraform	Défaut	Rôle
worker_scaling_mode	MANUAL	MANUAL ou AUTOMATIC
worker_instances	2	Instances en mode MANUAL
worker_min_instances / worker_max_instances	1 / 10	Bornes en mode AUTOMATIC
worker_cpu / worker_memory	1 / 1Gi	Dimensionnement par instance
worker_concurrency	8	Threads par instance
max_delivery_attempts	5	Tentatives avant DLQ
invoice_retention_days	365	Purge automatique des factures
deletion_protection	false	true en production
Variable d'environnement	Exemple	Rôle
GCP_PROJECT	mon-projet	Projet (aucune valeur codée en dur)
PUBSUB_SUBSCRIPTION_ID	orders-events-sub	Abonnement consommé
FIRESTORE_DATABASE_ID	ecommerce	Base Firestore
INVOICE_BUCKET_NAME	mon-projet-invoices	Bucket des factures
WORKER_CONCURRENCY	8	Threads par instance
LOG_LEVEL	INFO	Journalisation
8. Tests
pip install -r worker/requirements.txt
python -m pytest tests/ -v     # 43 tests : paiement, schéma d'événement, PDF déterministe
9. Mise à l'échelle

    Débit intrinsèque : instances × threads (ex. 2 × 8 = 16 commandes en parallèle).
    Backpressure native via le FlowControl Pub/Sub — le worker ne sature jamais.
    Élastique : basculez en mode AUTOMATIC en une commande :

  terraform -chdir=terraform apply -var="worker_scaling_mode=AUTOMATIC" \
    -var="worker_min_instances=1" -var="worker_max_instances=10" ...

    Tutoriel Google : « Autoscale worker pools based on the Pub/Sub queue volume ».

10. Coûts

Un Worker Pool est facturé par instance (vCPU + mémoire, en continu). Avec la configuration par défaut (2 × 1 vCPU/1 Gi), le budget mensuel est continu et prévisible — calculatrice Google Cloud. Pour la démo : worker_instances=1 suffit.
11. Nettoyage
./destroy.sh MON-PROJET-GCP

Supprime le Worker Pool, Pub/Sub (DLQ comprise), la base Firestore et ses données, le bucket et les factures. Les API restent activées.
12. Structure du projet
worker-pool-pubsub/
├── deploy.sh / destroy.sh        # Déploiement / destruction en une commande
├── worker/                       # Code applicatif (image Docker)
│   ├── main.py                   # Assemblage + signaux + arrêt gracieux
│   ├── app/
│   │   ├── config.py             # Configuration par environnement
│   │   ├── logging_setup.py      # Journaux JSON Cloud Logging
│   │   ├── events.py             # Schéma order.created (strict → DLQ)
│   │   ├── payment.py            # Validation déterministe (pure)
│   │   ├── store.py              # Transactions Firestore + GCS + idempotence
│   │   ├── invoices.py           # Facture PDF déterministe (ReportLab)
│   │   ├── processor.py          # Orchestration + matrice ack/nack
│   │   ├── subscriber.py         # Streaming pull + pool de threads + drain
│   │   └── health.py             # Sondes /startupz et /healthz
│   ├── Dockerfile / requirements.txt
├── terraform/                    # Infrastructure complète (10 fichiers)
├── tools/                        # Simulateur et outillage de démo
├── tests/                        # 43 tests unitaires
└── docs/exemple-facture.pdf      # Facture générée par le code
13. Ressources officielles

    Déployer des worker pools sur Cloud Run
    Tutoriel : autoscaler un worker pool selon le volume Pub/Sub
    Cloud Run worker pools chez Estée Lauder Companies
    Temporal Serverless Workers sur Cloud Run worker pools
    Codelab : worker pool avec abonnement pull
    Terraform : google_cloud_run_v2_worker_pool
google-cloud, cloud-run, pubsub, firestore, terraform, event-driven-architecture, idempotency, python, google-cloud-partner, dead-letter-queue, distributed-systems
