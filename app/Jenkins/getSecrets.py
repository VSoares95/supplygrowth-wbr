import json
import os
import sys
from typing import Dict

from config_sm import ConfigBuilder, Config

# Secrets names should be in ARN format in case if they are using from another AWS account
secrets_arns: Dict[str, str] = {
    "secrets": "arn:aws:secretsmanager:eu-west-1:330652100360:secret:techops_automation/supply_excellence_secrets-KzqBYP", # to complete
    "service-accounts": "arn:aws:secretsmanager:eu-west-1:330652100360:secret:techops_automation/supply_excellence_services_account-Qfohsn",
    "str_secrets": "arn:aws:secretsmanager:eu-west-1:474902931812:secret:prod/data_platform/starburst/user/supply_excellence_ops-OckOTx",
    "supply_growth_pacodb": "arn:aws:secretsmanager:eu-west-1:330652100360:secret:techops_automation/supply_growth_pacodb-jgYaHP",
}

cb: ConfigBuilder = ConfigBuilder()
for name, arn in secrets_arns.items():
    cb.add_parameter(name, sm=arn)
config: Config = cb.build()

secrets: dict = json.loads(config.get_value("secrets"))
for secret_name, secret_value in secrets.items():
    os.environ[secret_name] = secret_value

secrets: dict = json.loads(config.get_value("service-accounts"))
for secret_name, secret_value in secrets.items():
    os.environ[secret_name] = secret_value

os.environ['supply_growth_pacodb'] = config.get_value("supply_growth_pacodb")

os.environ['starburst'] = config.get_value("str_secrets")

failure = os.system(sys.argv[1])
if failure:
    print('Execution of "%s" failed!\n' % sys.argv[1])
    sys.exit(1)
