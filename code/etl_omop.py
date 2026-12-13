"""
ETL : MIMIC-IV demo 2.2  ->  OMOP CDM v5.4 (base DuckDB)
Projet UE3 - Alisar FARADNA & Sarah BOUALLOU
Thème : insuffisance rénale aiguë (IRA) en réanimation

Lancement :  python3 code/etl_omop.py   (depuis le dossier "Projet UE3")
Résultat   :  entrepot_omop.duckdb      (recréé à chaque lancement -> reproductible)

Les règles appliquées ici sont celles documentées dans Rabbit-in-a-Hat
(mapping_UE3.json.gz / ETL_UE3.docx).
Les alignements terminologiques sont lus dans code/alignements/*.csv :
un concept_id vide = code non aligné -> 0 (convention OMOP « No matching concept »).
"""
from pathlib import Path
import duckdb

ICI = Path(__file__).resolve().parent
RACINE = ICI.parent
MIMIC = RACINE / "mimic-iv-clinical-database-demo-2.2" / "hosp"
ALIGN = ICI / "alignements"
SORTIE = RACINE / "entrepot_omop.duckdb"

# Concepts OMOP fixes utilisés dans les règles (à vérifier dans Athena)
MALE, FEMALE = 8507, 8532
INPATIENT_VISIT = 9201              # hospitalisation
ER_AND_INPATIENT_VISIT = 262        # urgences puis hospitalisation
EHR = 32817                         # provenance : dossier patient informatisé
LAB = 32856                         # provenance : résultat de laboratoire
EHR_PRESCRIPTION = 32838            # provenance : prescription du dossier
PRIMARY_DIAG, SECONDARY_DIAG = 32902, 32908


def source(table, **types):
    """Lit un fichier MIMIC d'origine (.csv.gz) sans le modifier."""
    chemin = MIMIC / f"{table}.csv.gz"
    t = ", ".join(f"'{k}': '{v}'" for k, v in types.items())
    return f"read_csv('{chemin}', header=true{', types={' + t + '}' if t else ''})"


def alignement(nom):
    return f"read_csv('{ALIGN / nom}', header=true, all_varchar=true)"


DDL = """
CREATE TABLE person (
  person_id INTEGER NOT NULL, gender_concept_id INTEGER NOT NULL, year_of_birth INTEGER NOT NULL,
  month_of_birth INTEGER, day_of_birth INTEGER, birth_datetime TIMESTAMP,
  race_concept_id INTEGER NOT NULL, ethnicity_concept_id INTEGER NOT NULL,
  location_id INTEGER, provider_id INTEGER, care_site_id INTEGER,
  person_source_value VARCHAR(50), gender_source_value VARCHAR(50), gender_source_concept_id INTEGER,
  race_source_value VARCHAR(50), race_source_concept_id INTEGER,
  ethnicity_source_value VARCHAR(50), ethnicity_source_concept_id INTEGER);

CREATE TABLE observation_period (
  observation_period_id INTEGER NOT NULL, person_id INTEGER NOT NULL,
  observation_period_start_date DATE NOT NULL, observation_period_end_date DATE NOT NULL,
  period_type_concept_id INTEGER NOT NULL);

CREATE TABLE visit_occurrence (
  visit_occurrence_id INTEGER NOT NULL, person_id INTEGER NOT NULL, visit_concept_id INTEGER NOT NULL,
  visit_start_date DATE NOT NULL, visit_start_datetime TIMESTAMP,
  visit_end_date DATE NOT NULL, visit_end_datetime TIMESTAMP,
  visit_type_concept_id INTEGER NOT NULL, provider_id INTEGER, care_site_id INTEGER,
  visit_source_value VARCHAR(50), visit_source_concept_id INTEGER,
  admitted_from_concept_id INTEGER, admitted_from_source_value VARCHAR(50),
  discharged_to_concept_id INTEGER, discharged_to_source_value VARCHAR(50),
  preceding_visit_occurrence_id INTEGER);

CREATE TABLE condition_occurrence (
  condition_occurrence_id INTEGER NOT NULL, person_id INTEGER NOT NULL, condition_concept_id INTEGER NOT NULL,
  condition_start_date DATE NOT NULL, condition_start_datetime TIMESTAMP,
  condition_end_date DATE, condition_end_datetime TIMESTAMP,
  condition_type_concept_id INTEGER NOT NULL, condition_status_concept_id INTEGER,
  stop_reason VARCHAR(20), provider_id INTEGER, visit_occurrence_id INTEGER, visit_detail_id INTEGER,
  condition_source_value VARCHAR(50), condition_source_concept_id INTEGER,
  condition_status_source_value VARCHAR(50));

CREATE TABLE drug_exposure (
  drug_exposure_id INTEGER NOT NULL, person_id INTEGER NOT NULL, drug_concept_id INTEGER NOT NULL,
  drug_exposure_start_date DATE NOT NULL, drug_exposure_start_datetime TIMESTAMP,
  drug_exposure_end_date DATE NOT NULL, drug_exposure_end_datetime TIMESTAMP, verbatim_end_date DATE,
  drug_type_concept_id INTEGER NOT NULL, stop_reason VARCHAR(20), refills INTEGER, quantity FLOAT,
  days_supply INTEGER, sig VARCHAR, route_concept_id INTEGER, lot_number VARCHAR(50),
  provider_id INTEGER, visit_occurrence_id INTEGER, visit_detail_id INTEGER,
  drug_source_value VARCHAR(50), drug_source_concept_id INTEGER,
  route_source_value VARCHAR(50), dose_unit_source_value VARCHAR(50));

CREATE TABLE measurement (
  measurement_id INTEGER NOT NULL, person_id INTEGER NOT NULL, measurement_concept_id INTEGER NOT NULL,
  measurement_date DATE NOT NULL, measurement_datetime TIMESTAMP, measurement_time VARCHAR(10),
  measurement_type_concept_id INTEGER NOT NULL, operator_concept_id INTEGER,
  value_as_number FLOAT, value_as_concept_id INTEGER, unit_concept_id INTEGER,
  range_low FLOAT, range_high FLOAT, provider_id INTEGER, visit_occurrence_id INTEGER,
  visit_detail_id INTEGER, measurement_source_value VARCHAR(50), measurement_source_concept_id INTEGER,
  unit_source_value VARCHAR(50), unit_source_concept_id INTEGER, value_source_value VARCHAR(50),
  measurement_event_id BIGINT, meas_event_field_concept_id INTEGER);

CREATE TABLE death (
  person_id INTEGER NOT NULL, death_date DATE NOT NULL, death_datetime TIMESTAMP,
  death_type_concept_id INTEGER, cause_concept_id INTEGER, cause_source_value VARCHAR(50),
  cause_source_concept_id INTEGER);

-- Table OMOP standard pour stocker nos alignements « maison »
CREATE TABLE source_to_concept_map (
  source_code VARCHAR(50) NOT NULL, source_concept_id INTEGER NOT NULL,
  source_vocabulary_id VARCHAR(20) NOT NULL, source_code_description VARCHAR(255),
  target_concept_id INTEGER NOT NULL, target_vocabulary_id VARCHAR(20) NOT NULL,
  valid_start_date DATE NOT NULL, valid_end_date DATE NOT NULL, invalid_reason VARCHAR(1));
"""


def main():
    SORTIE.unlink(missing_ok=True)          # on repart de zéro à chaque fois
    Path(str(SORTIE) + ".wal").unlink(missing_ok=True)
    db = duckdb.connect(str(SORTIE))
    db.execute(DDL)

    # ---------- Tables d'alignement (concept_id vide -> 0) ----------
    db.execute(f"""CREATE TEMP TABLE al_cond AS SELECT icd_code, CAST(icd_version AS INTEGER) AS icd_version,
        libelle_source, COALESCE(TRY_CAST(concept_id_source AS INTEGER), 0) AS concept_id_source,
        COALESCE(TRY_CAST(concept_id AS INTEGER), 0) AS concept_id FROM {alignement('conditions.csv')}""")
    db.execute(f"""CREATE TEMP TABLE al_mes AS SELECT CAST(itemid AS INTEGER) AS itemid, libelle_source,
        COALESCE(TRY_CAST(concept_id AS INTEGER), 0) AS concept_id FROM {alignement('mesures.csv')}""")
    db.execute(f"""CREATE TEMP TABLE al_med AS SELECT lower(mot_cle) AS mot_cle, libelle,
        COALESCE(TRY_CAST(concept_id AS INTEGER), 0) AS concept_id FROM {alignement('medicaments.csv')}""")
    db.execute(f"""CREATE TEMP TABLE al_unit AS SELECT unite_source,
        COALESCE(TRY_CAST(concept_id AS INTEGER), 0) AS concept_id FROM {alignement('unites.csv')}""")
    db.execute(f"""CREATE TEMP TABLE al_voie AS SELECT route_source,
        COALESCE(TRY_CAST(concept_id AS INTEGER), 0) AS concept_id FROM {alignement('voies.csv')}""")

    # ---------- PERSON (patients) ----------
    db.execute(f"""INSERT INTO person (person_id, gender_concept_id, year_of_birth, race_concept_id,
            ethnicity_concept_id, person_source_value, gender_source_value, gender_source_concept_id)
        SELECT subject_id,
               CASE gender WHEN 'M' THEN {MALE} WHEN 'F' THEN {FEMALE} ELSE 0 END,
               anchor_year - anchor_age,          -- année de naissance (dates décalées par MIMIC)
               0, 0,                               -- race / ethnicité non renseignées
               CAST(subject_id AS VARCHAR), gender, 0
        FROM {source('patients')}""")

    # ---------- DEATH (patients.dod non vide) ----------
    db.execute(f"""INSERT INTO death (person_id, death_date, death_type_concept_id)
        SELECT subject_id, CAST(dod AS DATE), {EHR}
        FROM {source('patients')} WHERE dod IS NOT NULL""")

    # ---------- VISIT_OCCURRENCE (admissions) ----------
    db.execute(f"""INSERT INTO visit_occurrence (visit_occurrence_id, person_id, visit_concept_id,
            visit_start_date, visit_start_datetime, visit_end_date, visit_end_datetime,
            visit_type_concept_id, visit_source_value, visit_source_concept_id,
            admitted_from_concept_id, admitted_from_source_value,
            discharged_to_concept_id, discharged_to_source_value)
        SELECT hadm_id, subject_id,
               CASE WHEN edregtime IS NOT NULL THEN {ER_AND_INPATIENT_VISIT} ELSE {INPATIENT_VISIT} END,
               CAST(admittime AS DATE), admittime, CAST(dischtime AS DATE), dischtime,
               {EHR}, CAST(hadm_id AS VARCHAR), 0,
               0, admission_location, 0, discharge_location
        FROM {source('admissions')}""")

    # ---------- CONDITION_OCCURRENCE (diagnoses_icd + date d'admission) ----------
    db.execute(f"""INSERT INTO condition_occurrence (condition_occurrence_id, person_id, condition_concept_id,
            condition_start_date, condition_start_datetime, condition_type_concept_id,
            condition_status_concept_id, visit_occurrence_id, condition_source_value,
            condition_source_concept_id, condition_status_source_value)
        SELECT ROW_NUMBER() OVER (ORDER BY d.subject_id, d.hadm_id, d.seq_num),
               d.subject_id,
               COALESCE(al.concept_id, 0),                     -- concept SNOMED standard
               CAST(a.admittime AS DATE), a.admittime,         -- pas de date dans diagnoses_icd
               {EHR},
               CASE WHEN d.seq_num = 1 THEN {PRIMARY_DIAG} ELSE {SECONDARY_DIAG} END,
               d.hadm_id, d.icd_code,
               COALESCE(al.concept_id_source, 0),              -- concept ICD9CM / ICD10CM
               CAST(d.seq_num AS VARCHAR)
        FROM {source('diagnoses_icd', icd_code='VARCHAR')} d
        JOIN {source('admissions')} a ON a.hadm_id = d.hadm_id
        LEFT JOIN al_cond al ON al.icd_code = d.icd_code AND al.icd_version = d.icd_version""")

    # ---------- MEASUREMENT (labevents) ----------
    db.execute(f"""INSERT INTO measurement (measurement_id, person_id, measurement_concept_id,
            measurement_date, measurement_datetime, measurement_type_concept_id,
            value_as_number, unit_concept_id, range_low, range_high, visit_occurrence_id,
            measurement_source_value, measurement_source_concept_id, unit_source_value, value_source_value)
        SELECT l.labevent_id, l.subject_id,
               COALESCE(al.concept_id, 0),                     -- concept LOINC
               CAST(l.charttime AS DATE), l.charttime, {LAB},
               l.valuenum, COALESCE(u.concept_id, 0), l.ref_range_lower, l.ref_range_upper,
               l.hadm_id,                                      -- NULL si examen hors séjour (gardé)
               CAST(l.itemid AS VARCHAR), 0, l.valueuom, l.value
        FROM {source('labevents', value='VARCHAR', comments='VARCHAR')} l
        LEFT JOIN al_mes al ON al.itemid = l.itemid
        LEFT JOIN al_unit u ON u.unite_source = l.valueuom""")
        # comments (texte libre) volontairement NON chargé : risque de données identifiantes

    # ---------- DRUG_EXPOSURE (prescriptions) ----------
    db.execute(f"""INSERT INTO drug_exposure (drug_exposure_id, person_id, drug_concept_id,
            drug_exposure_start_date, drug_exposure_start_datetime,
            drug_exposure_end_date, drug_exposure_end_datetime, drug_type_concept_id,
            sig, route_concept_id, visit_occurrence_id, drug_source_value, drug_source_concept_id,
            route_source_value, dose_unit_source_value)
        WITH p AS (
            SELECT ROW_NUMBER() OVER (ORDER BY subject_id, starttime, pharmacy_id) AS id, *
            FROM {source('prescriptions', ndc='VARCHAR', dose_val_rx='VARCHAR', gsn='VARCHAR')}),
        match AS (   -- molécule reconnue dans le nom (alignement au niveau de l'ingrédient)
            SELECT p.id, al.concept_id FROM p JOIN al_med al ON lower(p.drug) LIKE '%' || al.mot_cle || '%'
            QUALIFY ROW_NUMBER() OVER (PARTITION BY p.id ORDER BY length(al.mot_cle) DESC) = 1)
        SELECT p.id, p.subject_id, COALESCE(m.concept_id, 0),
               CAST(p.starttime AS DATE), p.starttime,
               CAST(COALESCE(p.stoptime, p.starttime) AS DATE), p.stoptime,   -- fin obligatoire
               {EHR_PRESCRIPTION},
               concat_ws(' ', p.dose_val_rx, p.dose_unit_rx),
               COALESCE(v.concept_id, 0), p.hadm_id, left(p.drug, 50), 0,
               p.route, p.dose_unit_rx
        FROM p LEFT JOIN match m ON m.id = p.id
        LEFT JOIN al_voie v ON v.route_source = p.route""")

    # ---------- OBSERVATION_PERIOD (dérivée : 1ère -> dernière date connue) ----------
    db.execute(f"""INSERT INTO observation_period
        SELECT ROW_NUMBER() OVER (ORDER BY person_id), person_id, MIN(d), MAX(d), {EHR}
        FROM (SELECT person_id, visit_start_date d FROM visit_occurrence
              UNION ALL SELECT person_id, visit_end_date FROM visit_occurrence
              UNION ALL SELECT person_id, measurement_date FROM measurement
              UNION ALL SELECT person_id, drug_exposure_start_date FROM drug_exposure
              UNION ALL SELECT person_id, drug_exposure_end_date FROM drug_exposure)
        GROUP BY person_id""")

    # ---------- SOURCE_TO_CONCEPT_MAP (traçabilité de nos alignements) ----------
    db.execute("""INSERT INTO source_to_concept_map
        SELECT icd_code, concept_id_source, CASE icd_version WHEN 9 THEN 'ICD9CM' ELSE 'ICD10CM' END,
               libelle_source, concept_id, 'SNOMED', DATE '1970-01-01', DATE '2099-12-31', NULL
        FROM al_cond WHERE concept_id <> 0
        UNION ALL SELECT CAST(itemid AS VARCHAR), 0, 'MIMIC_LAB', libelle_source, concept_id, 'LOINC',
               DATE '1970-01-01', DATE '2099-12-31', NULL FROM al_mes WHERE concept_id <> 0
        UNION ALL SELECT mot_cle, 0, 'MIMIC_DRUG', libelle, concept_id, 'RxNorm',
               DATE '1970-01-01', DATE '2099-12-31', NULL FROM al_med WHERE concept_id <> 0""")

    # ---------- Bilan ----------
    print("\nEntrepôt créé :", SORTIE)
    for t in ["person", "death", "observation_period", "visit_occurrence", "condition_occurrence",
              "measurement", "drug_exposure", "source_to_concept_map"]:
        print(f"  {t:<24} {db.execute(f'SELECT COUNT(*) FROM {t}').fetchone()[0]:>7} lignes")
    print("\nLignes alignées sur un concept standard (concept_id <> 0) :")
    for t, c in [("condition_occurrence", "condition_concept_id"), ("measurement", "measurement_concept_id"),
                 ("drug_exposure", "drug_concept_id")]:
        n, ok = db.execute(f"SELECT COUNT(*), COUNT(*) FILTER (WHERE {c} <> 0) FROM {t}").fetchone()
        print(f"  {t:<24} {ok:>6} / {n} ({100 * ok / n:.1f} %)")
    db.execute("CHECKPOINT")
    db.close()


if __name__ == "__main__":
    main()
