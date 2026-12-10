"""
Comprehensive tests for clifpy.utils.comorbidity module.

This module tests the calculate_cci function with comprehensive coverage including:
- All ICD codes from cci.yaml configuration
- Different input types and data formats
- Hierarchy logic (assign0) functionality
- Edge cases and error handling
- Data type consistency verification
"""

import pytest
import pandas as pd
import polars as pl
import numpy as np
from unittest.mock import Mock, patch, MagicMock
from pathlib import Path

from clifpy.utils.comorbidity import calculate_cci, _load_cci_config, _apply_hierarchy_logic, _calculate_cci_score, calculate_elix, _load_elix_config, _calculate_elix_score


class TestCalculateCCI:
    """Main test class for calculate_cci function."""

    @pytest.fixture
    def sample_hospital_diagnosis_df(self):
        """Create a sample hospital diagnosis DataFrame for testing."""
        return pd.DataFrame({
            'hospitalization_id': ['HOSP_001', 'HOSP_001', 'HOSP_002', 'HOSP_003', 'HOSP_003'],
            'diagnosis_code': ['I21.45', 'E10.1', 'K25.5', 'I50.9', 'E11.2'],
            'diagnosis_code_format': ['ICD10CM', 'ICD10CM', 'ICD10CM', 'ICD10CM', 'ICD10CM']
        })

    @pytest.fixture
    def all_conditions_df(self):
        """
        Create a DataFrame with ICD codes representing all 17 CCI conditions.
        Based on the actual codes from cci.yaml.
        Uses separate hospitalizations for hierarchical conditions to avoid conflicts.
        """
        data = []

        # Non-hierarchical conditions - all in one hospitalization
        non_hierarchical = [
            ('I21', 'myocardial_infarction'),           # MI
            ('I50', 'congestive_heart_failure'),       # CHF
            ('I70', 'peripheral_vascular_disease'),    # PVD
            ('I63', 'cerebrovascular_disease'),        # Stroke
            ('F00', 'dementia'),                       # Dementia
            ('J44', 'chronic_pulmonary_disease'),      # COPD
            ('M05', 'connective_tissue_disease'),      # Rheumatoid arthritis
            ('K25', 'peptic_ulcer_disease'),           # Peptic ulcer
            ('G81', 'hemiplegia'),                     # Hemiplegia
            ('N18', 'renal_disease'),                  # Renal disease
            ('B20', 'aids')                            # AIDS
        ]

        for code, condition in non_hierarchical:
            data.append({
                'hospitalization_id': 'HOSP_NON_HIER',
                'diagnosis_code': code,
                'diagnosis_code_format': 'ICD10CM'
            })

        # Hierarchical conditions - separate hospitalizations to test each independently
        hierarchical = [
            ('B18', 'mild_liver_disease', 'HOSP_LIVER_MILD'),
            ('E100', 'diabetes_uncomplicated', 'HOSP_DIABETES_MILD'),
            ('C50', 'cancer', 'HOSP_CANCER'),
            ('I850', 'moderate_severe_liver_disease', 'HOSP_LIVER_SEVERE'),
            ('E102', 'diabetes_with_complications', 'HOSP_DIABETES_SEVERE'),
            ('C78', 'metastatic_solid_tumor', 'HOSP_METASTATIC')
        ]

        for code, condition, hosp_id in hierarchical:
            data.append({
                'hospitalization_id': hosp_id,
                'diagnosis_code': code,
                'diagnosis_code_format': 'ICD10CM'
            })

        return pd.DataFrame(data)

    @pytest.fixture
    def hierarchy_test_df(self):
        """Create DataFrame to test hierarchy logic (assign0)."""
        return pd.DataFrame({
            'hospitalization_id': ['HOSP_H1', 'HOSP_H1', 'HOSP_H2', 'HOSP_H2', 'HOSP_H3', 'HOSP_H3'],
            'diagnosis_code': [
                'E102',   # diabetes_with_complications
                'E100',   # diabetes_uncomplicated (should be 0 due to hierarchy)
                'I850',   # moderate_severe_liver_disease
                'K700',   # mild_liver_disease (should be 0 due to hierarchy)
                'C78',    # metastatic_solid_tumor
                'C20'     # cancer (should be 0 due to hierarchy)
            ],
            'diagnosis_code_format': ['ICD10CM'] * 6
        })

    @pytest.fixture
    def mock_hospital_diagnosis_object(self, sample_hospital_diagnosis_df):
        """Create a mock HospitalDiagnosis object for testing."""
        mock_obj = Mock()
        mock_obj.df = sample_hospital_diagnosis_df
        return mock_obj

    def test_calculate_cci_with_pandas_dataframe(self, sample_hospital_diagnosis_df):
        """Test calculate_cci with pandas DataFrame input."""
        result = calculate_cci(sample_hospital_diagnosis_df)

        # Verify result structure
        assert isinstance(result, pd.DataFrame)
        assert 'hospitalization_id' in result.columns
        assert 'cci_score' in result.columns

        # Verify data types - all should be integers
        for col in result.columns:
            if col != 'hospitalization_id':
                assert result[col].dtype in [np.int32, np.int64], f"Column {col} should be integer, got {result[col].dtype}"

    def test_calculate_cci_with_polars_dataframe(self, sample_hospital_diagnosis_df):
        """Test calculate_cci with polars DataFrame input."""
        pl_df = pl.from_pandas(sample_hospital_diagnosis_df)
        result = calculate_cci(pl_df)

        # Verify result structure
        assert isinstance(result, pd.DataFrame)
        assert 'hospitalization_id' in result.columns
        assert 'cci_score' in result.columns

    def test_calculate_cci_with_hospital_diagnosis_object(self, mock_hospital_diagnosis_object):
        """Test calculate_cci with HospitalDiagnosis object input."""
        result = calculate_cci(mock_hospital_diagnosis_object)

        # Verify result structure
        assert isinstance(result, pd.DataFrame)
        assert 'hospitalization_id' in result.columns
        assert 'cci_score' in result.columns

    def test_calculate_cci_invalid_input_type(self):
        """Test calculate_cci with invalid input type raises ValueError."""
        with pytest.raises(ValueError, match="hospital_diagnosis must be"):
            calculate_cci("invalid_input")

    def test_calculate_cci_all_conditions_present(self, all_conditions_df):
        """Test calculate_cci with all 17 CCI conditions present."""
        result = calculate_cci(all_conditions_df, hierarchy=False)

        # Should have all 17 condition columns plus hospitalization_id and cci_score
        expected_columns = {
            'hospitalization_id', 'cci_score',
            'myocardial_infarction', 'congestive_heart_failure', 'peripheral_vascular_disease',
            'cerebrovascular_disease', 'dementia', 'chronic_pulmonary_disease',
            'connective_tissue_disease', 'peptic_ulcer_disease', 'mild_liver_disease',
            'diabetes_uncomplicated', 'diabetes_with_complications', 'hemiplegia',
            'renal_disease', 'cancer', 'moderate_severe_liver_disease',
            'metastatic_solid_tumor', 'aids'
        }

        assert set(result.columns) == expected_columns

        # Verify all conditions are detected across all hospitalizations
        condition_checks = {
            'HOSP_NON_HIER': ['myocardial_infarction', 'congestive_heart_failure', 'peripheral_vascular_disease',
                             'cerebrovascular_disease', 'dementia', 'chronic_pulmonary_disease',
                             'connective_tissue_disease', 'peptic_ulcer_disease', 'hemiplegia',
                             'renal_disease', 'aids'],
            'HOSP_LIVER_MILD': ['mild_liver_disease'],
            'HOSP_DIABETES_MILD': ['diabetes_uncomplicated'],
            'HOSP_CANCER': ['cancer'],
            'HOSP_LIVER_SEVERE': ['moderate_severe_liver_disease'],
            'HOSP_DIABETES_SEVERE': ['diabetes_with_complications'],
            'HOSP_METASTATIC': ['metastatic_solid_tumor']
        }

        for hosp_id, conditions in condition_checks.items():
            hosp_row = result[result['hospitalization_id'] == hosp_id].iloc[0]
            for condition in conditions:
                assert hosp_row[condition] == 1, f"Condition {condition} should be 1 in {hosp_id}, got {hosp_row[condition]}"

    def test_calculate_cci_score_calculation(self):
        """Test CCI score calculation with known conditions and weights."""
        # Create test data with specific conditions and known weights
        test_df = pd.DataFrame({
            'hospitalization_id': ['HOSP_TEST'],
            'diagnosis_code': ['I50'],  # CHF (weight=2)
            'diagnosis_code_format': ['ICD10CM']
        })

        result = calculate_cci(test_df)

        # CHF has weight 2, so CCI score should be 2
        assert result.iloc[0]['cci_score'] == 2
        assert result.iloc[0]['congestive_heart_failure'] == 1

    def test_hierarchy_logic_diabetes(self, hierarchy_test_df):
        """Test hierarchy logic for diabetes conditions."""
        result = calculate_cci(hierarchy_test_df, hierarchy=True)

        # HOSP_H1 has both diabetes conditions - uncomplicated should be 0
        h1_row = result[result['hospitalization_id'] == 'HOSP_H1'].iloc[0]
        assert h1_row['diabetes_with_complications'] == 1
        assert h1_row['diabetes_uncomplicated'] == 0  # Should be 0 due to hierarchy

    def test_hierarchy_logic_liver_disease(self, hierarchy_test_df):
        """Test hierarchy logic for liver disease conditions."""
        result = calculate_cci(hierarchy_test_df, hierarchy=True)

        # HOSP_H2 has both liver conditions - mild should be 0
        h2_row = result[result['hospitalization_id'] == 'HOSP_H2'].iloc[0]
        assert h2_row['moderate_severe_liver_disease'] == 1
        assert h2_row['mild_liver_disease'] == 0  # Should be 0 due to hierarchy

    def test_hierarchy_logic_cancer(self, hierarchy_test_df):
        """Test hierarchy logic for cancer conditions."""
        result = calculate_cci(hierarchy_test_df, hierarchy=True)

        # HOSP_H3 has both cancer conditions - localized should be 0
        h3_row = result[result['hospitalization_id'] == 'HOSP_H3'].iloc[0]
        assert h3_row['metastatic_solid_tumor'] == 1
        assert h3_row['cancer'] == 0  # Should be 0 due to hierarchy

    def test_hierarchy_disabled(self, hierarchy_test_df):
        """Test that hierarchy logic can be disabled."""
        result = calculate_cci(hierarchy_test_df, hierarchy=False)

        # With hierarchy=False, both conditions in each pair should be 1
        h1_row = result[result['hospitalization_id'] == 'HOSP_H1'].iloc[0]
        assert h1_row['diabetes_with_complications'] == 1
        assert h1_row['diabetes_uncomplicated'] == 1  # Should be 1 when hierarchy disabled

    def test_icd_code_preprocessing(self):
        """Test that ICD codes are properly preprocessed (decimal removal)."""
        test_df = pd.DataFrame({
            'hospitalization_id': ['HOSP_TEST'],
            'diagnosis_code': ['I21.45'],  # Should match I21 prefix
            'diagnosis_code_format': ['ICD10CM']
        })

        result = calculate_cci(test_df)

        # I21.45 should be processed to I21 and match myocardial_infarction
        assert result.iloc[0]['myocardial_infarction'] == 1

    def test_non_icd10cm_codes_filtered(self):
        """Test that non-ICD10CM codes are filtered out."""
        test_df = pd.DataFrame({
            'hospitalization_id': ['HOSP_TEST', 'HOSP_TEST'],
            'diagnosis_code': ['I21', '410.1'],  # I21 is ICD10CM, 410.1 is ICD9
            'diagnosis_code_format': ['ICD10CM', 'ICD9CM']
        })

        result = calculate_cci(test_df)

        # Only ICD10CM code should be processed
        assert result.iloc[0]['myocardial_infarction'] == 1

    def test_empty_dataframe(self):
        """Test calculate_cci with empty DataFrame."""
        empty_df = pd.DataFrame(columns=['hospitalization_id', 'diagnosis_code', 'diagnosis_code_format'])

        result = calculate_cci(empty_df)

        # Should return empty DataFrame with correct columns
        assert len(result) == 0
        assert 'hospitalization_id' in result.columns
        assert 'cci_score' in result.columns

    def test_no_matching_codes(self):
        """Test with valid DataFrame but no matching ICD codes."""
        test_df = pd.DataFrame({
            'hospitalization_id': ['HOSP_TEST'],
            'diagnosis_code': ['Z99.9'],  # Not a CCI condition
            'diagnosis_code_format': ['ICD10CM']
        })

        result = calculate_cci(test_df)

        # Should have row with all conditions = 0 and cci_score = 0
        assert len(result) == 1
        assert result.iloc[0]['cci_score'] == 0

    def test_multiple_hospitalizations(self):
        """Test calculate_cci with multiple hospitalizations."""
        test_df = pd.DataFrame({
            'hospitalization_id': ['HOSP_001', 'HOSP_001', 'HOSP_002'],
            'diagnosis_code': ['I21', 'I50', 'E100'],
            'diagnosis_code_format': ['ICD10CM', 'ICD10CM', 'ICD10CM']
        })

        result = calculate_cci(test_df)

        # Should have 2 rows (one per hospitalization)
        assert len(result) == 2

        # HOSP_001 should have MI + CHF
        hosp1 = result[result['hospitalization_id'] == 'HOSP_001'].iloc[0]
        assert hosp1['myocardial_infarction'] == 1
        assert hosp1['congestive_heart_failure'] == 1

        # HOSP_002 should have diabetes uncomplicated
        hosp2 = result[result['hospitalization_id'] == 'HOSP_002'].iloc[0]
        assert hosp2['diabetes_uncomplicated'] == 1

    def test_data_types_consistency(self, all_conditions_df):
        """Test that all columns (except hospitalization_id) are integers."""
        result = calculate_cci(all_conditions_df)

        for col in result.columns:
            if col == 'hospitalization_id':
                continue  # Skip ID column

            # All condition and score columns should be integer types
            assert result[col].dtype in [np.int32, np.int64], \
                f"Column {col} should be integer type, got {result[col].dtype}"

            # Values should be 0 or 1 for conditions, or non-negative integer for cci_score
            if col == 'cci_score':
                assert (result[col] >= 0).all(), f"CCI score should be non-negative"
            else:
                assert result[col].isin([0, 1]).all(), f"Condition {col} should be 0 or 1"

    def test_specific_icd_codes_from_yaml(self):
        """Test specific ICD codes from each condition category in cci.yaml."""
        test_cases = [
            # (ICD_code, expected_condition, description)
            ('I22', 'myocardial_infarction', 'Subsequent STEMI'),
            ('I099', 'congestive_heart_failure', 'Rheumatic heart failure'),
            ('I731', 'peripheral_vascular_disease', 'Thromboangiitis obliterans'),
            ('G45', 'cerebrovascular_disease', 'TIA'),
            ('F01', 'dementia', 'Vascular dementia'),
            ('J60', 'chronic_pulmonary_disease', 'Pneumoconiosis'),
            ('M32', 'connective_tissue_disease', 'Systemic lupus'),
            ('K26', 'peptic_ulcer_disease', 'Duodenal ulcer'),
            ('B18', 'mild_liver_disease', 'Chronic viral hepatitis'),
            ('E149', 'diabetes_uncomplicated', 'Unspecified diabetes'),
            ('E103', 'diabetes_with_complications', 'Type 1 with ophthalmic complications'),
            ('G041', 'hemiplegia', 'Acute flaccid myelitis'),
            ('I120', 'renal_disease', 'Hypertensive CKD'),
            ('C25', 'cancer', 'Pancreatic cancer'),
            ('I850', 'moderate_severe_liver_disease', 'Esophageal varices'),
            ('C79', 'metastatic_solid_tumor', 'Secondary neoplasm'),
            ('B21', 'aids', 'HIV with associated malignancy')
        ]

        for icd_code, expected_condition, description in test_cases:
            test_df = pd.DataFrame({
                'hospitalization_id': ['TEST_HOSP'],
                'diagnosis_code': [icd_code],
                'diagnosis_code_format': ['ICD10CM']
            })

            result = calculate_cci(test_df)

            assert result.iloc[0][expected_condition] == 1, \
                f"ICD code {icd_code} ({description}) should map to {expected_condition}"

    @patch('clifpy.utils.comorbidity._load_cci_config')
    def test_config_loading_error(self, mock_load_config):
        """Test behavior when CCI config cannot be loaded."""
        mock_load_config.side_effect = FileNotFoundError("Config file not found")

        test_df = pd.DataFrame({
            'hospitalization_id': ['HOSP_TEST'],
            'diagnosis_code': ['I21'],
            'diagnosis_code_format': ['ICD10CM']
        })

        with pytest.raises(FileNotFoundError):
            calculate_cci(test_df)

    def test_missing_required_columns(self):
        """Test behavior with missing required columns."""
        # Missing diagnosis_code_format column
        test_df = pd.DataFrame({
            'hospitalization_id': ['HOSP_TEST'],
            'diagnosis_code': ['I21']
        })

        with pytest.raises(Exception):  # Should raise some exception for missing column
            calculate_cci(test_df)


class TestHelperFunctions:
    """Test helper functions used by calculate_cci."""

    @pytest.fixture
    def sample_config(self):
        """Sample CCI configuration for testing."""
        return {
            'weights': {
                'condition_a': 1,
                'condition_b': 2,
                'condition_c': 0
            },
            'hierarchies': {
                'test_hierarchy': ['condition_severe', 'condition_mild']
            }
        }

    def test_apply_hierarchy_logic(self, sample_config):
        """Test _apply_hierarchy_logic function."""
        # Create test DataFrame with hierarchical conditions
        test_df = pl.DataFrame({
            'hospitalization_id': ['HOSP_1'],
            'condition_severe': [1],
            'condition_mild': [1]
        })

        result = _apply_hierarchy_logic(test_df, sample_config['hierarchies'])

        # Mild condition should be set to 0 when severe is present
        assert result['condition_severe'][0] == 1
        assert result['condition_mild'][0] == 0

    def test_calculate_cci_score(self, sample_config):
        """Test _calculate_cci_score function."""
        test_df = pl.DataFrame({
            'hospitalization_id': ['HOSP_1'],
            'condition_a': [1],
            'condition_b': [1],
            'condition_c': [1]
        })

        result = _calculate_cci_score(test_df, sample_config['weights'])

        # Score should be 1*1 + 1*2 + 1*0 = 3
        assert result['cci_score'][0] == 3

    def test_load_cci_config(self):
        """Test _load_cci_config function loads real config."""
        config = _load_cci_config()

        # Verify config structure
        assert 'name' in config
        assert 'weights' in config
        assert 'diagnosis_code_mappings' in config
        assert 'hierarchies' in config
        assert 'ICD10CM' in config['diagnosis_code_mappings']

        # Verify all 17 conditions are present
        conditions = list(config['diagnosis_code_mappings']['ICD10CM'].keys())
        assert len(conditions) == 17

        # Verify weights for all conditions
        assert len(config['weights']) == 17

    def test_comprehensive_score_calculation(self):
        """Test comprehensive CCI score calculation with multiple conditions."""
        # Create test with conditions that have known weights
        test_df = pd.DataFrame({
            'hospitalization_id': ['HOSP_SCORE_TEST', 'HOSP_SCORE_TEST', 'HOSP_SCORE_TEST'],
            'diagnosis_code': ['I50', 'N18', 'E102'],  # CHF(2) + Renal(1) + DiabComp(1) = 4
            'diagnosis_code_format': ['ICD10CM', 'ICD10CM', 'ICD10CM']
        })

        result = calculate_cci(test_df)

        # Expected score: CHF(2) + Renal(1) + DiabWithComp(1) = 4
        assert result.iloc[0]['cci_score'] == 4
        assert result.iloc[0]['congestive_heart_failure'] == 1
        assert result.iloc[0]['renal_disease'] == 1
        assert result.iloc[0]['diabetes_with_complications'] == 1

    def test_hierarchy_complex_scenario(self):
        """Test complex hierarchy scenario with multiple overlapping conditions."""
        test_df = pd.DataFrame({
            'hospitalization_id': ['COMPLEX_HIER'] * 6,
            'diagnosis_code': ['E100', 'E102', 'B18', 'I850', 'C50', 'C78'],
            'diagnosis_code_format': ['ICD10CM'] * 6
        })

        result = calculate_cci(test_df, hierarchy=True)

        hosp_row = result.iloc[0]

        # Diabetes: only complications should be counted
        assert hosp_row['diabetes_with_complications'] == 1
        assert hosp_row['diabetes_uncomplicated'] == 0

        # Liver: only severe should be counted
        assert hosp_row['moderate_severe_liver_disease'] == 1
        assert hosp_row['mild_liver_disease'] == 0

        # Cancer: only metastatic should be counted
        assert hosp_row['metastatic_solid_tumor'] == 1
        assert hosp_row['cancer'] == 0

        # Expected score: diabetes_comp(1) + severe_liver(4) + metastatic(6) = 11
        assert hosp_row['cci_score'] == 11

    def test_rare_icd_codes(self):
        """Test with rare but valid ICD codes from the configuration."""
        rare_codes = [
            ('P290', 'congestive_heart_failure'),      # Congenital heart failure
            ('Z944', 'mild_liver_disease'),            # Liver transplant status
            ('I982', 'moderate_severe_liver_disease'), # Esophageal varices w/o bleeding
            ('G041', 'hemiplegia'),                    # Acute flaccid myelitis
            ('Z958', 'peripheral_vascular_disease')    # Peripheral vascular prosthesis
        ]

        for code, expected_condition in rare_codes:
            test_df = pd.DataFrame({
                'hospitalization_id': ['RARE_CODE_TEST'],
                'diagnosis_code': [code],
                'diagnosis_code_format': ['ICD10CM']
            })

            result = calculate_cci(test_df)
            assert result.iloc[0][expected_condition] == 1, \
                f"Rare code {code} should map to {expected_condition}"

    def test_maximum_possible_score(self):
        """Test maximum possible CCI score with all highest-weight conditions."""
        # Conditions with highest weights (avoiding hierarchy conflicts)
        max_weight_df = pd.DataFrame({
            'hospitalization_id': ['MAX_SCORE'] * 4,
            'diagnosis_code': ['C78', 'I850', 'I50', 'F00'],  # Metastatic(6) + SevereLiver(4) + CHF(2) + Dementia(2) = 14
            'diagnosis_code_format': ['ICD10CM'] * 4
        })

        result = calculate_cci(max_weight_df)

        # Expected maximum realistic score
        assert result.iloc[0]['cci_score'] == 14
        assert result.iloc[0]['metastatic_solid_tumor'] == 1
        assert result.iloc[0]['moderate_severe_liver_disease'] == 1
        assert result.iloc[0]['congestive_heart_failure'] == 1
        assert result.iloc[0]['dementia'] == 1


class TestCalculateElix:
    """Test class for calculate_elix function."""

    @pytest.fixture
    def sample_elix_diagnosis_df(self):
        """Create a sample hospital diagnosis DataFrame for Elixhauser testing."""
        return pd.DataFrame({
            'hospitalization_id': ['HOSP_001', 'HOSP_001', 'HOSP_002', 'HOSP_003', 'HOSP_003'],
            'diagnosis_code': ['I50.9', 'E10.1', 'C78.5', 'I11.0', 'F32.1'],
            'diagnosis_code_format': ['ICD10CM', 'ICD10CM', 'ICD10CM', 'ICD10CM', 'ICD10CM']
        })

    @pytest.fixture
    def all_elix_conditions_df(self):
        """
        Create a DataFrame with ICD codes representing all 31 Elixhauser conditions.
        Based on the actual codes from elixhauser.yaml.
        Uses separate hospitalizations for hierarchical conditions to avoid conflicts.
        """
        data = []

        # Non-hierarchical conditions - all in one hospitalization
        non_hierarchical = [
            ('I50', 'congestive_heart_failure'),
            ('I48', 'cardiac_arrhythmias'),
            ('I34', 'valvular_disease'),
            ('I26', 'pulmonary_circulation_disorders'),
            ('I70', 'peripheral_vascular_disorders'),
            ('G81', 'paralysis'),
            ('G20', 'other_neurological_disorders'),
            ('J44', 'chronic_pulmonary_disease'),
            ('E00', 'hypothyroidism'),
            ('N18', 'renal_failure'),
            ('B18', 'liver_disease'),
            ('K257', 'peptic_ulcer_disease_excluding_bleeding'),
            ('B20', 'aids_hiv'),
            ('C81', 'lymphoma'),
            ('M05', 'rheumatoid_arthritis_collagen_vascular_disease'),
            ('D65', 'coagulopathy'),
            ('E66', 'obesity'),
            ('E40', 'weight_loss'),
            ('E86', 'fluid_and_electrolyte_disorders'),
            ('D500', 'blood_loss_anemia'),
            ('D51', 'deficiency_anemia'),
            ('F10', 'alcohol_abuse'),
            ('F11', 'drug_abuse'),
            ('F20', 'psychoses'),
            ('F32', 'depression')
        ]

        for code, condition in non_hierarchical:
            data.append({
                'hospitalization_id': 'HOSP_NON_HIER',
                'diagnosis_code': code,
                'diagnosis_code_format': 'ICD10CM'
            })

        # Hierarchical conditions - separate hospitalizations to test each independently
        hierarchical = [
            ('I10', 'hypertension_uncomplicated', 'HOSP_HTN_UNCOMP'),
            ('I11', 'hypertension_complicated', 'HOSP_HTN_COMP'),
            ('E100', 'diabetes_uncomplicated', 'HOSP_DM_UNCOMP'),
            ('E102', 'diabetes_complicated', 'HOSP_DM_COMP'),
            ('C50', 'solid_tumor_without_metastasis', 'HOSP_SOLID_TUMOR'),
            ('C78', 'metastatic_cancer', 'HOSP_METASTATIC')
        ]

        for code, condition, hosp_id in hierarchical:
            data.append({
                'hospitalization_id': hosp_id,
                'diagnosis_code': code,
                'diagnosis_code_format': 'ICD10CM'
            })

        return pd.DataFrame(data)

    @pytest.fixture
    def elix_hierarchy_test_df(self):
        """Create DataFrame to test Elixhauser hierarchy logic (assign0)."""
        return pd.DataFrame({
            'hospitalization_id': ['HOSP_H1', 'HOSP_H1', 'HOSP_H2', 'HOSP_H2', 'HOSP_H3', 'HOSP_H3'],
            'diagnosis_code': [
                'I11',    # hypertension_complicated
                'I10',    # hypertension_uncomplicated (should be 0 due to hierarchy)
                'E102',   # diabetes_complicated
                'E100',   # diabetes_uncomplicated (should be 0 due to hierarchy)
                'C78',    # metastatic_cancer
                'C20'     # solid_tumor_without_metastasis (should be 0 due to hierarchy)
            ],
            'diagnosis_code_format': ['ICD10CM'] * 6
        })

    def test_calculate_elix_with_pandas_dataframe(self, sample_elix_diagnosis_df):
        """Test calculate_elix with pandas DataFrame input."""
        result = calculate_elix(sample_elix_diagnosis_df)

        # Verify result structure
        assert isinstance(result, pd.DataFrame)
        assert 'hospitalization_id' in result.columns
        assert 'elix_score' in result.columns

        # Verify data types - all should be integers
        for col in result.columns:
            if col != 'hospitalization_id':
                assert result[col].dtype in [np.int32, np.int64], f"Column {col} should be integer, got {result[col].dtype}"

    def test_calculate_elix_with_polars_dataframe(self, sample_elix_diagnosis_df):
        """Test calculate_elix with polars DataFrame input."""
        pl_df = pl.from_pandas(sample_elix_diagnosis_df)
        result = calculate_elix(pl_df)

        # Verify result structure
        assert isinstance(result, pd.DataFrame)
        assert 'hospitalization_id' in result.columns
        assert 'elix_score' in result.columns

    def test_calculate_elix_invalid_input_type(self):
        """Test calculate_elix with invalid input type raises ValueError."""
        with pytest.raises(ValueError, match="hospital_diagnosis must be"):
            calculate_elix("invalid_input")

    def test_calculate_elix_all_conditions_present(self, all_elix_conditions_df):
        """Test calculate_elix with all 31 Elixhauser conditions present."""
        result = calculate_elix(all_elix_conditions_df, hierarchy=False)

        # Should have all 31 condition columns plus hospitalization_id and elix_score
        expected_columns = {
            'hospitalization_id', 'elix_score',
            'congestive_heart_failure', 'cardiac_arrhythmias', 'valvular_disease',
            'pulmonary_circulation_disorders', 'peripheral_vascular_disorders',
            'hypertension_uncomplicated', 'hypertension_complicated', 'paralysis',
            'other_neurological_disorders', 'chronic_pulmonary_disease',
            'diabetes_uncomplicated', 'diabetes_complicated', 'hypothyroidism',
            'renal_failure', 'liver_disease', 'peptic_ulcer_disease_excluding_bleeding',
            'aids_hiv', 'lymphoma', 'metastatic_cancer', 'solid_tumor_without_metastasis',
            'rheumatoid_arthritis_collagen_vascular_disease', 'coagulopathy',
            'obesity', 'weight_loss', 'fluid_and_electrolyte_disorders',
            'blood_loss_anemia', 'deficiency_anemia', 'alcohol_abuse',
            'drug_abuse', 'psychoses', 'depression'
        }

        assert set(result.columns) == expected_columns

        # Verify all conditions are detected across all hospitalizations
        condition_checks = {
            'HOSP_NON_HIER': ['congestive_heart_failure', 'cardiac_arrhythmias', 'valvular_disease',
                             'pulmonary_circulation_disorders', 'peripheral_vascular_disorders',
                             'paralysis', 'other_neurological_disorders', 'chronic_pulmonary_disease',
                             'hypothyroidism', 'renal_failure', 'liver_disease',
                             'peptic_ulcer_disease_excluding_bleeding', 'aids_hiv', 'lymphoma',
                             'rheumatoid_arthritis_collagen_vascular_disease', 'coagulopathy',
                             'obesity', 'weight_loss', 'fluid_and_electrolyte_disorders',
                             'blood_loss_anemia', 'deficiency_anemia', 'alcohol_abuse',
                             'drug_abuse', 'psychoses', 'depression'],
            'HOSP_HTN_UNCOMP': ['hypertension_uncomplicated'],
            'HOSP_HTN_COMP': ['hypertension_complicated'],
            'HOSP_DM_UNCOMP': ['diabetes_uncomplicated'],
            'HOSP_DM_COMP': ['diabetes_complicated'],
            'HOSP_SOLID_TUMOR': ['solid_tumor_without_metastasis'],
            'HOSP_METASTATIC': ['metastatic_cancer']
        }

        for hosp_id, conditions in condition_checks.items():
            hosp_row = result[result['hospitalization_id'] == hosp_id].iloc[0]
            for condition in conditions:
                assert hosp_row[condition] == 1, f"Condition {condition} should be 1 in {hosp_id}, got {hosp_row[condition]}"

    def test_calculate_elix_score_calculation(self):
        """Test Elixhauser score calculation with known conditions and weights."""
        # Create test data with specific conditions and known weights
        test_df = pd.DataFrame({
            'hospitalization_id': ['HOSP_TEST'],
            'diagnosis_code': ['I50'],  # CHF (weight=7)
            'diagnosis_code_format': ['ICD10CM']
        })

        result = calculate_elix(test_df)

        # CHF has weight 7, so Elixhauser score should be 7
        assert result.iloc[0]['elix_score'] == 7
        assert result.iloc[0]['congestive_heart_failure'] == 1

    def test_elix_hierarchy_logic_hypertension(self, elix_hierarchy_test_df):
        """Test hierarchy logic for hypertension conditions."""
        result = calculate_elix(elix_hierarchy_test_df, hierarchy=True)

        # HOSP_H1 has both hypertension conditions - uncomplicated should be 0
        h1_row = result[result['hospitalization_id'] == 'HOSP_H1'].iloc[0]
        assert h1_row['hypertension_complicated'] == 1
        assert h1_row['hypertension_uncomplicated'] == 0  # Should be 0 due to hierarchy

    def test_elix_hierarchy_logic_diabetes(self, elix_hierarchy_test_df):
        """Test hierarchy logic for diabetes conditions."""
        result = calculate_elix(elix_hierarchy_test_df, hierarchy=True)

        # HOSP_H2 has both diabetes conditions - uncomplicated should be 0
        h2_row = result[result['hospitalization_id'] == 'HOSP_H2'].iloc[0]
        assert h2_row['diabetes_complicated'] == 1
        assert h2_row['diabetes_uncomplicated'] == 0  # Should be 0 due to hierarchy

    def test_elix_hierarchy_logic_cancer(self, elix_hierarchy_test_df):
        """Test hierarchy logic for cancer conditions."""
        result = calculate_elix(elix_hierarchy_test_df, hierarchy=True)

        # HOSP_H3 has both cancer conditions - solid tumor should be 0
        h3_row = result[result['hospitalization_id'] == 'HOSP_H3'].iloc[0]
        assert h3_row['metastatic_cancer'] == 1
        assert h3_row['solid_tumor_without_metastasis'] == 0  # Should be 0 due to hierarchy

    def test_elix_hierarchy_disabled(self, elix_hierarchy_test_df):
        """Test that hierarchy logic can be disabled."""
        result = calculate_elix(elix_hierarchy_test_df, hierarchy=False)

        # With hierarchy=False, both conditions in each pair should be 1
        h1_row = result[result['hospitalization_id'] == 'HOSP_H1'].iloc[0]
        assert h1_row['hypertension_complicated'] == 1
        assert h1_row['hypertension_uncomplicated'] == 1  # Should be 1 when hierarchy disabled

    def test_elix_van_walraven_weights(self):
        """Test van Walraven weights calculation."""
        # Test with conditions having specific van Walraven weights
        test_df = pd.DataFrame({
            'hospitalization_id': ['HOSP_VW_TEST', 'HOSP_VW_TEST', 'HOSP_VW_TEST'],
            'diagnosis_code': ['C78', 'I50', 'E66'],  # Metastatic(12) + CHF(7) + Obesity(-4) = 15
            'diagnosis_code_format': ['ICD10CM', 'ICD10CM', 'ICD10CM']
        })

        result = calculate_elix(test_df)

        # Expected score: Metastatic(12) + CHF(7) + Obesity(-4) = 15
        assert result.iloc[0]['elix_score'] == 15
        assert result.iloc[0]['metastatic_cancer'] == 1
        assert result.iloc[0]['congestive_heart_failure'] == 1
        assert result.iloc[0]['obesity'] == 1

    def test_elix_specific_icd_codes_from_yaml(self):
        """Test specific ICD codes from each condition category in elixhauser.yaml."""
        test_cases = [
            ('I099', 'congestive_heart_failure', 'Rheumatic heart failure'),
            ('I441', 'cardiac_arrhythmias', 'Atrioventricular block'),
            ('A520', 'valvular_disease', 'Syphilitic aortic valve disease'),
            ('I26', 'pulmonary_circulation_disorders', 'Pulmonary embolism'),
            ('I731', 'peripheral_vascular_disorders', 'Thromboangiitis obliterans'),
            ('I10', 'hypertension_uncomplicated', 'Essential hypertension'),
            ('I11', 'hypertension_complicated', 'Hypertensive heart disease'),
            ('G041', 'paralysis', 'Acute flaccid myelitis'),
            ('G10', 'other_neurological_disorders', 'Huntington disease'),
            ('J40', 'chronic_pulmonary_disease', 'Bronchitis'),
            ('E100', 'diabetes_uncomplicated', 'Type 1 diabetes mellitus'),
            ('E102', 'diabetes_complicated', 'Type 1 diabetes with kidney complications'),
            ('E00', 'hypothyroidism', 'Congenital iodine-deficiency syndrome'),
            ('I120', 'renal_failure', 'Hypertensive chronic kidney disease'),
            ('B18', 'liver_disease', 'Chronic viral hepatitis'),
            ('K257', 'peptic_ulcer_disease_excluding_bleeding', 'Gastric ulcer'),
            ('B20', 'aids_hiv', 'HIV disease resulting in infective parasitic diseases'),
            ('C81', 'lymphoma', 'Hodgkin lymphoma'),
            ('C78', 'metastatic_cancer', 'Secondary neoplasm of respiratory organs'),
            ('C25', 'solid_tumor_without_metastasis', 'Malignant neoplasm of pancreas'),
            ('M05', 'rheumatoid_arthritis_collagen_vascular_disease', 'Rheumatoid arthritis with rheumatoid factor'),
            ('D65', 'coagulopathy', 'Disseminated intravascular coagulation'),
            ('E66', 'obesity', 'Overweight and obesity'),
            ('E40', 'weight_loss', 'Kwashiorkor'),
            ('E86', 'fluid_and_electrolyte_disorders', 'Volume depletion'),
            ('D500', 'blood_loss_anemia', 'Iron deficiency anemia secondary to blood loss'),
            ('D51', 'deficiency_anemia', 'Vitamin B12 deficiency anemia'),
            ('F10', 'alcohol_abuse', 'Mental and behavioural disorders due to use of alcohol'),
            ('F11', 'drug_abuse', 'Mental and behavioural disorders due to use of opioids'),
            ('F20', 'psychoses', 'Schizophrenia'),
            ('F32', 'depression', 'Depressive episode')
        ]

        for icd_code, expected_condition, description in test_cases:
            test_df = pd.DataFrame({
                'hospitalization_id': ['TEST_HOSP'],
                'diagnosis_code': [icd_code],
                'diagnosis_code_format': ['ICD10CM']
            })

            result = calculate_elix(test_df)

            assert result.iloc[0][expected_condition] == 1, \
                f"ICD code {icd_code} ({description}) should map to {expected_condition}"

    def test_elix_data_types_consistency(self, all_elix_conditions_df):
        """Test that all columns (except hospitalization_id) are integers."""
        result = calculate_elix(all_elix_conditions_df)

        for col in result.columns:
            if col == 'hospitalization_id':
                continue  # Skip ID column

            # All condition and score columns should be integer types
            assert result[col].dtype in [np.int32, np.int64], \
                f"Column {col} should be integer type, got {result[col].dtype}"

            # Values should be 0 or 1 for conditions, or integer for elix_score
            if col == 'elix_score':
                assert all(isinstance(val, (int, np.integer)) for val in result[col]), \
                    f"Elixhauser score should be integer"
            else:
                assert result[col].isin([0, 1]).all(), f"Condition {col} should be 0 or 1"

    def test_elix_empty_dataframe(self):
        """Test calculate_elix with empty DataFrame."""
        empty_df = pd.DataFrame(columns=['hospitalization_id', 'diagnosis_code', 'diagnosis_code_format'])

        result = calculate_elix(empty_df)

        # Should return empty DataFrame with correct columns
        assert len(result) == 0
        assert 'hospitalization_id' in result.columns
        assert 'elix_score' in result.columns

    def test_elix_complex_hierarchy_scenario(self):
        """Test complex hierarchy scenario with multiple overlapping conditions."""
        test_df = pd.DataFrame({
            'hospitalization_id': ['COMPLEX_HIER'] * 6,
            'diagnosis_code': ['I10', 'I11', 'E100', 'E102', 'C50', 'C78'],
            'diagnosis_code_format': ['ICD10CM'] * 6
        })

        result = calculate_elix(test_df, hierarchy=True)

        hosp_row = result.iloc[0]

        # Hypertension: only complicated should be counted
        assert hosp_row['hypertension_complicated'] == 1
        assert hosp_row['hypertension_uncomplicated'] == 0

        # Diabetes: only complicated should be counted
        assert hosp_row['diabetes_complicated'] == 1
        assert hosp_row['diabetes_uncomplicated'] == 0

        # Cancer: only metastatic should be counted
        assert hosp_row['metastatic_cancer'] == 1
        assert hosp_row['solid_tumor_without_metastasis'] == 0

        # Expected score: hypertension_comp(0) + diabetes_comp(0) + metastatic(12) = 12
        assert hosp_row['elix_score'] == 12

    def test_load_elix_config(self):
        """Test _load_elix_config function loads real config."""
        config = _load_elix_config()

        # Verify config structure
        assert 'name' in config
        assert 'weights' in config
        assert 'diagnosis_code_mappings' in config
        assert 'hierarchies' in config
        assert 'ICD10CM' in config['diagnosis_code_mappings']

        # Verify all 31 conditions are present
        conditions = list(config['diagnosis_code_mappings']['ICD10CM'].keys())
        assert len(conditions) == 31

        # Verify weights for all conditions
        assert len(config['weights']) == 31

    def test_elix_maximum_realistic_score(self):
        """Test maximum realistic Elixhauser score with highest-weight conditions."""
        # Conditions with highest van Walraven weights (avoiding hierarchy conflicts)
        max_weight_df = pd.DataFrame({
            'hospitalization_id': ['MAX_ELIX_SCORE'] * 6,
            'diagnosis_code': ['C78', 'B18', 'C81', 'I50', 'G81', 'G20'],  # Metastatic(12) + Liver(11) + Lymphoma(9) + CHF(7) + Paralysis(7) + Neuro(6) = 52
            'diagnosis_code_format': ['ICD10CM'] * 6
        })

        result = calculate_elix(max_weight_df)

        # Expected high score
        assert result.iloc[0]['elix_score'] == 52
        assert result.iloc[0]['metastatic_cancer'] == 1
        assert result.iloc[0]['liver_disease'] == 1
        assert result.iloc[0]['lymphoma'] == 1
        assert result.iloc[0]['congestive_heart_failure'] == 1
        assert result.iloc[0]['paralysis'] == 1
        assert result.iloc[0]['other_neurological_disorders'] == 1

def _quiet_cci(df, **kwargs):
    """calculate_cci without its config banner and progress bar."""
    import contextlib, io
    with contextlib.redirect_stdout(io.StringIO()), contextlib.redirect_stderr(io.StringIO()):
        return calculate_cci(df, **kwargs)


def _one_hosp(codes, fmt='ICD10CM'):
    return pd.DataFrame({
        'hospitalization_id': ['H1'] * len(codes),
        'diagnosis_code': codes,
        'diagnosis_code_format': [fmt] * len(codes),
    })


def _dotted(prefix):
    """Turn a YAML prefix into a real billable ICD-10-CM code as sites store it ('E119' -> 'E11.9')."""
    return prefix if len(prefix) == 3 else f"{prefix[:3]}.{prefix[3:]}"


class TestCCIRealWorldCodes:
    """
    Regression tests for codes written with dots, as hospital_diagnosis holds them.

    clifpy < 0.4.0 cut codes at the dot ("E11.9" -> "E11"), so no 4-character
    prefix (E119, K766, I252, ...) could match: diabetes and moderate/severe
    liver disease were always 0, and MI, PVD, CHF and renal disease were undercounted.
    The older tests above use dot-free codes ('E100'), which hid it.
    """

    @pytest.mark.parametrize('code,condition', [
        ('E11.9', 'diabetes_uncomplicated'),
        ('E11.65', 'diabetes_uncomplicated'),
        ('E11.649', 'diabetes_uncomplicated'),
        ('E10.10', 'diabetes_uncomplicated'),
        ('E13.9', 'diabetes_uncomplicated'),
        ('E11.22', 'diabetes_with_complications'),
        ('E11.40', 'diabetes_with_complications'),
        ('E11.3599', 'diabetes_with_complications'),
        ('E11.51', 'diabetes_with_complications'),
        ('E10.21', 'diabetes_with_complications'),
        ('K76.6', 'moderate_severe_liver_disease'),
        ('K72.90', 'moderate_severe_liver_disease'),
        ('I85.00', 'moderate_severe_liver_disease'),
        ('K70.30', 'mild_liver_disease'),
        ('I25.2', 'myocardial_infarction'),
        ('I73.9', 'peripheral_vascular_disease'),
        ('I42.9', 'congestive_heart_failure'),
        ('Z99.2', 'renal_disease'),
        ('I12.0', 'renal_disease'),
    ])
    def test_dotted_code_maps(self, code, condition):
        result = _quiet_cci(_one_hosp([code]), hierarchy=False)
        assert result.iloc[0][condition] == 1, f"{code} should map to {condition}"

    def test_every_yaml_prefix_matches_in_dotted_form(self):
        """Each prefix in cci.yaml, written with a dot, flags its own condition."""
        mappings = _load_cci_config()['diagnosis_code_mappings']['ICD10CM']
        rows = []
        for condition, info in mappings.items():
            for prefix in info['codes']:
                rows.append({'hospitalization_id': f'{condition}|{prefix}',
                             'diagnosis_code': _dotted(prefix) + ('1' if len(prefix) == 3 else ''),
                             'diagnosis_code_format': 'ICD10CM'})
        result = _quiet_cci(pd.DataFrame(rows), hierarchy=False)
        missed = [hid for hid, row in result.set_index('hospitalization_id').iterrows()
                  if row[hid.split('|')[0]] != 1]
        assert not missed, f"Prefixes that did not match in dotted form: {missed}"

    def test_dotted_and_undotted_codes_agree(self):
        mappings = _load_cci_config()['diagnosis_code_mappings']['ICD10CM']
        prefixes = [p for info in mappings.values() for p in info['codes']]
        dotted = pd.DataFrame({'hospitalization_id': prefixes,
                               'diagnosis_code': [_dotted(p) for p in prefixes],
                               'diagnosis_code_format': 'ICD10CM'})
        undotted = dotted.assign(diagnosis_code=prefixes)
        a = _quiet_cci(dotted).set_index('hospitalization_id').sort_index()
        b = _quiet_cci(undotted).set_index('hospitalization_id').sort_index()
        pd.testing.assert_frame_equal(a, b)

    def test_diabetes_hierarchy_with_dotted_codes(self):
        result = _quiet_cci(_one_hosp(['E11.9', 'E11.22']))
        row = result.iloc[0]
        assert row['diabetes_with_complications'] == 1
        assert row['diabetes_uncomplicated'] == 0
        assert row['cci_score'] == 1

    def test_uncomplicated_diabetes_flagged_but_weight_zero(self):
        """Quan 2011 gives uncomplicated diabetes weight 0: flag 1, score 0."""
        row = _quiet_cci(_one_hosp(['E11.9'])).iloc[0]
        assert row['diabetes_uncomplicated'] == 1
        assert row['cci_score'] == 0

    def test_liver_hierarchy_with_dotted_codes(self):
        row = _quiet_cci(_one_hosp(['K70.30', 'K76.6'])).iloc[0]
        assert row['moderate_severe_liver_disease'] == 1
        assert row['mild_liver_disease'] == 0
        assert row['cci_score'] == 4

    def test_non_diabetes_e_codes_do_not_match(self):
        """E10/E11 prefixes must not catch neighbouring endocrine codes."""
        row = _quiet_cci(_one_hosp(['E16.2', 'E03.9', 'E87.1', 'E78.5'])).iloc[0]
        assert row['diabetes_uncomplicated'] == 0
        assert row['diabetes_with_complications'] == 0

    @pytest.mark.parametrize('code', ['E08.65', 'E09.9', 'O24.410', 'Z79.4'])
    def test_codes_outside_quan_mapping_are_not_diabetes(self, code):
        """
        Quan's list is built from WHO ICD-10, so ICD-10-CM-only codes (E08, E09),
        gestational diabetes and insulin use are not diabetes here. This pins the
        current mapping, so a change to it is a deliberate decision.
        """
        row = _quiet_cci(_one_hosp([code])).iloc[0]
        assert row['diabetes_uncomplicated'] == 0
        assert row['diabetes_with_complications'] == 0


class TestCCIInputRobustness:
    """Data-quality variations sites send that must not silently drop codes."""

    @pytest.mark.parametrize('code', [' E11.9', 'E11.9 ', '\tE11.9\n', 'e11.9', 'E119', 'e119',
                                      'E11. 9', 'E 11.9', 'E11 9', ' e 11 . 9 '])
    def test_code_whitespace_and_case(self, code):
        assert _quiet_cci(_one_hosp([code])).iloc[0]['diabetes_uncomplicated'] == 1

    @pytest.mark.parametrize('fmt', ['ICD10CM', 'icd10cm', 'Icd10Cm', ' ICD10CM', 'ICD10CM '])
    def test_format_whitespace_and_case(self, fmt):
        result = _quiet_cci(_one_hosp(['E11.22'], fmt=fmt))
        assert len(result) == 1
        assert result.iloc[0]['diabetes_with_complications'] == 1

    @pytest.mark.parametrize('fmt', ['ICD9CM', 'ICD-10-CM', 'ICD10', None])
    def test_other_formats_are_dropped(self, fmt):
        """Only the permissible value ICD10CM is scored; other spellings are a site mapping issue."""
        assert len(_quiet_cci(_one_hosp(['E11.9'], fmt=fmt))) == 0

    def test_pandas_categorical_columns(self):
        df = _one_hosp(['E11.9', 'E11.22'])
        df['diagnosis_code'] = df['diagnosis_code'].astype('category')
        df['diagnosis_code_format'] = df['diagnosis_code_format'].astype('category')
        row = _quiet_cci(df).iloc[0]
        assert row['diabetes_with_complications'] == 1

    def test_pyarrow_string_columns(self):
        df = _one_hosp(['E11.9']).astype({'diagnosis_code': 'string[pyarrow]',
                                          'diagnosis_code_format': 'string[pyarrow]'})
        assert _quiet_cci(df).iloc[0]['diabetes_uncomplicated'] == 1

    def test_null_codes_score_zero_not_nan(self):
        df = pd.DataFrame({'hospitalization_id': ['H1', 'H2', 'H2'],
                           'diagnosis_code': [None, None, 'E11.22'],
                           'diagnosis_code_format': 'ICD10CM'})
        result = _quiet_cci(df).set_index('hospitalization_id')
        assert not result.isna().any().any()
        assert result.loc['H1', 'cci_score'] == 0
        assert result.loc['H2', 'diabetes_with_complications'] == 1
        assert result['cci_score'].dtype in (np.int32, np.int64)

    def test_integer_hospitalization_id_returned_as_string(self):
        df = _one_hosp(['E11.9']).assign(hospitalization_id=[12345])
        result = _quiet_cci(df)
        assert result.iloc[0]['hospitalization_id'] == '12345'

    def test_hospitalization_id_is_a_column_not_index(self):
        result = _quiet_cci(_one_hosp(['E11.9']))
        assert 'hospitalization_id' in result.columns

    def test_elix_shares_dotted_code_handling(self):
        import contextlib, io
        with contextlib.redirect_stdout(io.StringIO()), contextlib.redirect_stderr(io.StringIO()):
            result = calculate_elix(_one_hosp([' E11.22 ', None]))
        assert not result.isna().any().any()
        assert result.drop(columns=['hospitalization_id', 'elix_score']).to_numpy().sum() >= 1
