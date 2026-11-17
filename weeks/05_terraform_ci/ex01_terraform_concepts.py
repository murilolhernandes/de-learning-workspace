"""Exercise: Terraform and CI concepts. Run:  pytest tests/test_w05_terraform.py"""

# Replace each None with True or False.
FACTS = {
    "plan_changes_real_infrastructure": False,
    "apply_changes_real_infrastructure": True,
    "state_should_be_committed_to_git": False,
    "variables_let_one_config_serve_dev_and_prod": True,
    "credentials_belong_in_tf_files": False,
}

# The commands CI runs. Open .github/workflows/ci.yml and copy them exactly.
CI_LINT_COMMAND = "ruff check ."
CI_TEST_COMMAND = "pytest"
