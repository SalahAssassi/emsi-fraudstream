# Registre des activités de traitement — FraudStream

> Registre tenu au titre de l'**article 30 du RGPD**, pour le projet pédagogique FraudStream (EMSI, 5IIR).
> Les données utilisées sont **synthétiques** (jeu public Kaggle « Credit Card Transactions Fraud Detection », généré par l'outil Sparkov) : aucune personne réelle n'est concernée. Nous les traitons néanmoins **comme si elles étaient réelles**, pour démontrer la démarche.

## 1. Fiche de traitement

| Rubrique | Contenu |
|---|---|
| **Nom du traitement** | Détection de fraude sur les transactions par carte bancaire en temps réel |
| **Responsable de traitement** | Banque (fictive) exploitant FraudStream — représentée par l'équipe projet |
| **Finalités** | 1) Détecter et bloquer les transactions frauduleuses ; 2) piloter l'activité de lutte contre la fraude (tableaux de bord agrégés) ; 3) entraîner et surveiller les modèles de détection |
| **Base légale** | Intérêt légitime du responsable (prévention de la fraude, considérant 47 du RGPD) et obligation légale de sécurité des paiements (DSP2) |
| **Personnes concernées** | Clients porteurs de cartes ; commerçants (personnes morales, hors RGPD sauf entrepreneurs individuels) |
| **Destinataires** | Analystes fraude (alertes pseudonymisées), analystes décisionnels (agrégats), data scientists (features pseudonymisées) ; aucun transfert hors UE |
| **Durées de conservation** | voir § 3 |
| **Mesures de sécurité** | voir § 4 |
| **Analyse d'impact (AIPD)** | Requise en production (profilage à grande échelle, données financières) — non réalisée dans le cadre pédagogique |

## 2. Données traitées et classification

Étiquettes utilisées dans le catalogue (`governance/catalogue/catalogue.yaml`) :
`PII.direct` (identifie directement), `PII.indirect` (identifie par recoupement), `PII.financier` (donnée bancaire), `PII.localisation`, `pseudonymise`, `public`.

| Donnée (source) | Étiquette | Où elle existe en clair | Traitement en Silver |
|---|---|---|---|
| `cc_num` (numéro de carte, PAN) | PII.financier, PII.direct | Kafka `transactions`, Bronze, PostgreSQL `cartes` | SHA-256 salé → `card_hash` ; PAN masqué 6+4 → `cc_masked` |
| `first`, `last` (prénom, nom) | PII.direct | Kafka, Bronze, PostgreSQL `clients` | **supprimés** |
| `street` (adresse) | PII.direct | Kafka, Bronze, PostgreSQL | **supprimée** |
| `dob` (date de naissance) | PII.indirect | Kafka, Bronze, PostgreSQL | → `age_band` (tranche d'âge de 10 ans) |
| `zip` (code postal) | PII.indirect, PII.localisation | Kafka, Bronze, PostgreSQL | → `zip3` (3 premiers chiffres) |
| `lat`, `long` (domicile) | PII.localisation | Kafka, Bronze, PostgreSQL | arrondis à 2 décimales (~1 km) |
| `job` (métier) | PII.indirect | Kafka, Bronze, PostgreSQL | **supprimé** |
| `gender`, `city`, `state`, `city_pop` | PII.indirect (faible) | partout | conservés (utiles aux analyses, non identifiants seuls) |
| `amt`, `category`, `merchant`, `trans_date_trans_time` | PII.financier (lié à une carte) | partout | conservés, rattachés au seul `card_hash` |
| `is_fraud` | — | partout | conservé (label) |

**Minimisation** : Gold, les features ML, les alertes et la base `analytics` (Superset) ne contiennent **aucune** donnée `PII.direct` : uniquement `card_hash`, `cc_masked`, `client_id` (identifiant technique) et des attributs généralisés. Vérifié : `inspect_silver.py` contrôle l'absence des colonnes nominatives (preuve 11).

## 3. Durées de conservation

| Zone | Contenu | Durée (cible production) | Dans le projet |
|---|---|---|---|
| Kafka `transactions` | messages bruts (PII en clair) | 13 mois (preuve de fraude, contestations) | infinie, **nécessaire au rejeu Kappa** de la démonstration |
| Kafka `cdc.public.*` | changements des référentiels | compactage (dernier état) | infinie (D33) |
| Bronze | copie brute | 13 mois | idem Kafka |
| Silver / Gold | pseudonymisé | 5 ans (obligations LCB-FT) | sans limite |
| `gold.fraud_alerts`, `fraud.alerts` | alertes pseudonymisées | 5 ans | sans limite |
| Quarantaine | lignes rejetées, PAN masqué | 3 mois | sans limite |
| Base `analytics` | agrégats + alertes pseudonymisées | recalculée à chaque publication | idem |

## 4. Mesures de sécurité

- **Pseudonymisation** dès Silver (SHA-256 salé, sel secret `PSEUDO_SALT` hors du code, dans `.env` jamais commité).
- **Secrets** : uniquement dans `.env` (ignoré par git), injectés par `docker compose` ; aucun mot de passe en dur dans le code.
- **Séparation des accès** (voir `governance/roles.md`) : comptes MinIO distincts par rôle, rôles PostgreSQL en lecture seule pour la restitution, rôles Superset.
- **Traçabilité** : chaque ligne Bronze garde topic/partition/offset ; Delta conserve l'historique des versions (`DESCRIBE HISTORY`) ; Airflow journalise chaque exécution ; MLflow trace chaque modèle.
- **Qualité** : Great Expectations + quarantaine, porte qualité avant publication.

## 5. Droits des personnes

| Droit | Mise en œuvre |
|---|---|
| Accès (art. 15) | requête par `client_id` sur Silver/Gold (pseudonymisé) et sur la source PostgreSQL |
| Rectification (art. 16) | UPDATE dans PostgreSQL → propagé automatiquement par CDC Debezium jusqu'à Silver |
| **Effacement (art. 17)** | `src/fraudspark/erase_client.py --client-id N --execute [--vacuum]` : supprime le client de PostgreSQL et de toutes les tables Delta (Bronze, Silver, Gold, features, alertes, quarantaine) ; `--vacuum` supprime physiquement les anciennes versions ; journal d'audit **sans donnée personnelle** dans `s3://lakehouse/governance/erasures/` |
| | **Procédure en deux passes** (testée, preuve 26) : 1) `--execute --vacuum` ; 2) attendre le passage de Bronze (les événements CDC de suppression contiennent l'image « avant » du client) ; 3) relancer `--execute --vacuum`. Vérification : une simulation doit afficher 0 ligne partout. |
| Opposition / limitation | marquage du client dans la source (hors périmètre du projet) |

**Limite connue de l'effacement** : le journal Kafka `transactions` ne permet pas de supprimer un message isolé. Les messages bruts du client y restent jusqu'à expiration de la rétention ; un rejeu Kappa ultérieur réintroduirait donc ses transactions dans Bronze. Réponses de production :
1. **crypto-shredding** : chiffrer les champs personnels avec une clé par client au niveau du producteur ; effacer = détruire la clé ;
2. ou **pseudonymiser dès le producteur** (Kafka ne reçoit jamais le PAN en clair) ;
3. et rejouer l'effacement (liste des clients effacés dans le journal d'audit) après tout rejeu.

## 6. Historique du registre

| Date | Modification |
|---|---|
| 07/12/2026 | Création du registre, classification des données, procédure d'effacement |
