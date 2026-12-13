# Projet UE3 – Entrepôt OMOP sur l'insuffisance rénale aiguë (MIMIC-IV demo)

Projet de l'UE3 « Entrepôts de données de santé », M2 Informatique biomédicale, Université Paris Cité (2026-2027).
Binôme : Sarah BOUALLOU et Alisar FARADNA.

On a construit un petit entrepôt au format OMOP CDM v5.4 à partir de MIMIC-IV demo 2.2 (100 patients),
centré sur l'insuffisance rénale aiguë (IRA) en réanimation, puis on a comparé des requêtes sur les codes
source et sur les concepts standard.

## Contenu du dépôt

| Dossier / fichier | Contenu |
| --- | --- |
| `scan/ScanReport.xlsx` | Profilage des tables MIMIC avec White Rabbit |
| `mapping/mapping_UE3.json.gz` | Mapping MIMIC → OMOP fait dans Rabbit-in-a-Hat |
| `mapping/ETL_UE3.docx`, `mapping/ETL_UE3_html/` | Documentation du mapping exportée depuis Rabbit-in-a-Hat |
| `code/etl_omop.py` | ETL Python + DuckDB : crée l'entrepôt OMOP |
| `code/requetes.py` | Requêtes de démonstration (codes source vs concepts standard) |
| `code/alignements/` | Alignements faits dans Athena : diagnostics (SNOMED), biologie (LOINC), médicaments (RxNorm), unités, voies |

## Données (non incluses)

Les données MIMIC ne sont pas dans le dépôt. Télécharger MIMIC-IV Clinical Database Demo 2.2 sur PhysioNet :
https://physionet.org/content/mimic-iv-demo/2.2/
et placer le dossier `mimic-iv-clinical-database-demo-2.2` à la racine du projet.

## Lancer le projet

```
pip install duckdb
python3 code/etl_omop.py     # crée entrepot_omop.duckdb à la racine
python3 code/requetes.py     # lance les requêtes
```

L'entrepôt est recréé à chaque lancement, donc le résultat est reproductible.

## Résultats principaux

- Entrepôt : 100 personnes, 275 visites, 31 décès.
- Requête sur les codes source (584% et N17%) : 35 patients, 70 séjours.
- Requête sur le concept standard 197320 (Acute kidney injury) : 32 patients, 64 séjours.
  La différence vient de N17.0, aligné sur un concept plus précis (45757466).
