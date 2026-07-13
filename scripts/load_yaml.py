import os
import logging as logger
import yaml

CONFIG_PATH = os.path.join(os.path.dirname(__file__), 'config.yaml')

# Reads and parses the YAML config file at the given path
def load_yaml(path=CONFIG_PATH):
    try:
        with open(path, 'r') as f:
            return yaml.safe_load(f)
        
    except FileNotFoundError:
        logger.error(f"Config file not found: {path}")
        raise

    except yaml.YAMLError:
        logger.error(f"Failed to parse YAML config: {path}")
        raise
