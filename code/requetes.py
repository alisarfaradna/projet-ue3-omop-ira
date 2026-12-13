"""
Étape 4 - Interrogation de l'entrepôt OMOP (thème IRA)
Lancement : python3 code/requetes.py   (après etl_omop.py)
"""
from pathlib import Path
import duckdb

BASE = Path(__file__).resolve().parent.parent / "entrepot_omop.duckdb"
db = duckdb.connect(str(BASE), read_only=True)


def montrer(titre, sql):
    print("\n" + "=" * 80 + f"\n{titre}\n" + "=" * 80)
    print(db.sql(sql))


# ---------------------------------------------------------------------------
# Requête 1 : retrouver les patients IRA
#   1a. sur les CODES SOURCE : il faut connaître et lister à la main les codes
#       des deux versions de la CIM (CIM-9 584.x ET CIM-10 N17.x).
#   1b. sur les CONCEPTS STANDARD : un seul concept SNOMED suffit, quelle que
#       soit la version de CIM utilisée par l'hôpital.
# ---------------------------------------------------------------------------
montrer("1a. Patients IRA via codes source (CIM-9 + CIM-10 listés à la main)", """
    SELECT COUNT(DISTINCT person_id) AS patients, COUNT(DISTINCT visit_occurrence_id) AS sejours
    FROM condition_occurrence
    WHERE condition_source_value LIKE '584%' OR condition_source_value LIKE 'N17%'
""")

montrer("1b. Patients IRA via concept standard SNOMED (alignement Athena)", """
    SELECT m.target_concept_id AS concept_snomed,
           COUNT(DISTINCT c.person_id) AS patients,
           COUNT(DISTINCT c.visit_occurrence_id) AS sejours,
           STRING_AGG(DISTINCT c.condition_source_value, ', ') AS codes_source_regroupes
    FROM condition_occurrence c
    JOIN source_to_concept_map m ON m.target_concept_id = c.condition_concept_id
    WHERE m.source_vocabulary_id IN ('ICD9CM', 'ICD10CM')
      AND (m.source_code LIKE '584%' OR m.source_code LIKE 'N17%')
    GROUP BY 1
""")

# ---------------------------------------------------------------------------
# Requête 2 : créatinine pendant le séjour IRA (pic et valeur la plus basse)
#   Utilise MEASUREMENT + VISIT_OCCURRENCE. La créatinine est repérée par son
#   concept LOINC si l'alignement est fait, sinon par le code source (itemid 50912).
# ---------------------------------------------------------------------------
montrer("2. Créatinine (mg/dL) pendant les séjours avec diagnostic d'IRA", """
    WITH sejours_ira AS (
        SELECT DISTINCT person_id, visit_occurrence_id FROM condition_occurrence
        WHERE condition_source_value LIKE '584%' OR condition_source_value LIKE 'N17%')
    SELECT s.person_id, s.visit_occurrence_id,
           COUNT(*) AS nb_dosages,
           MIN(m.value_as_number) AS creat_min,
           MAX(m.value_as_number) AS creat_max,
           ROUND(MAX(m.value_as_number) / NULLIF(MIN(m.value_as_number), 0), 1) AS ratio_max_min
    FROM sejours_ira s
    JOIN measurement m ON m.visit_occurrence_id = s.visit_occurrence_id
    WHERE m.measurement_source_value = '50912' AND m.value_as_number IS NOT NULL
    GROUP BY 1, 2 ORDER BY ratio_max_min DESC LIMIT 10
""")

# ---------------------------------------------------------------------------
# Requête 3 : médicaments liés au rein reçus par les patients IRA
#   Grâce à l'alignement au niveau de la molécule, toutes les présentations
#   (NDC, voies, dosages différents) sont regroupées sous un seul concept RxNorm.
# ---------------------------------------------------------------------------
montrer("3. Médicaments liés au rein chez les patients IRA (concepts RxNorm)", """
    WITH patients_ira AS (
        SELECT DISTINCT person_id FROM condition_occurrence
        WHERE condition_source_value LIKE '584%' OR condition_source_value LIKE 'N17%')
    SELECT m.source_code_description AS molecule, d.drug_concept_id,
           COUNT(DISTINCT d.person_id) AS patients, COUNT(*) AS prescriptions,
           COUNT(DISTINCT d.drug_source_value) AS libelles_source_differents
    FROM drug_exposure d
    JOIN patients_ira p USING (person_id)
    JOIN source_to_concept_map m
      ON m.target_concept_id = d.drug_concept_id AND m.source_vocabulary_id = 'MIMIC_DRUG'
    GROUP BY 1, 2 ORDER BY patients DESC
""")

# ---------------------------------------------------------------------------
# Requête 4 : exemple « clinique » demandé dans le cours
#   Patients IRA de 70 ans ou plus à l'admission, décédés ou non.
# ---------------------------------------------------------------------------
montrer("4. Patients IRA de 70 ans et plus : âge, sexe, décès", """
    SELECT DISTINCT p.person_id,
           YEAR(v.visit_start_date) - p.year_of_birth AS age_admission,
           p.gender_source_value AS sexe,
           CASE WHEN d.person_id IS NOT NULL THEN 'oui' ELSE 'non' END AS deces
    FROM condition_occurrence c
    JOIN visit_occurrence v ON v.visit_occurrence_id = c.visit_occurrence_id
    JOIN person p ON p.person_id = c.person_id
    LEFT JOIN death d ON d.person_id = p.person_id
    WHERE (c.condition_source_value LIKE '584%' OR c.condition_source_value LIKE 'N17%')
      AND YEAR(v.visit_start_date) - p.year_of_birth >= 70
    ORDER BY age_admission DESC
""")
