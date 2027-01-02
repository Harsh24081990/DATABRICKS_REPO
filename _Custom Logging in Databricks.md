# Custom logging in databricks

Utility class for logging to the databricks notebook.

This class leverages the databricks logger to log messages to the notebook.
TODO: This class will be updated to leverage UDAPLogger in the future.

```python
import re

from databricks.sdk.runtime import (
    spark,
    dbutils
)

class NotebookLogger:
    """
    Gets log4j logger and logs using the current pyspark notebook
    """

    MESSAGE_REGEX_PATTERN = r"[^a-zA-Z0-9_#?/.:;=,@&\- ]"

    def __init__(self):
        self.notebook_path = self.get_notebook_path()
        self.logger = self.get_notebook_logger()

    @staticmethod
    def get_notebook_path():
        notebook_path = ""
        try:
            notebook_dbutils = dbutils.notebook.entry_point.getDbutils()
            notebook_path = (
                notebook_dbutils.notebook().getContext().notebookPath().get()
            )
        except Exception as e:
            print("unable to find notebook name")
        return notebook_path

    def get_notebook_logger(self):
        notebook_path = self.notebook_path
        notebookname = notebook_path.rsplit("/", 1)[-1]

        logger = spark.sparkContext._jvm.org.apache.log4j
        custom_logger = logger.LogManager.getLogger(notebookname)
        return custom_logger

    def debug(self, log_message):
        self.logger.debug(re.sub(NotebookLogger.MESSAGE_REGEX_PATTERN, "", str(log_message)))

    def info(self, log_message):
        self.logger.info(re.sub(NotebookLogger.MESSAGE_REGEX_PATTERN, "", str(log_message)))

    def error(self, log_message):
        self.logger.error(re.sub(NotebookLogger.MESSAGE_REGEX_PATTERN, "", str(log_message)))

    def warn(self, log_message):
        self.logger.warn(re.sub(NotebookLogger.MESSAGE_REGEX_PATTERN, "", str(log_message)))

    def warning(self, log_message):
        self.logger.warn(re.sub(NotebookLogger.MESSAGE_REGEX_PATTERN, "", str(log_message)))


def exception_handler_decorator(logger, message):
    """This function is exception_handler_decorator"""

    def decorator(func):
        """This function is decorator"""

        def wrapper(*args, **kwargs):
            """This function is wrapper"""
            try:
                logger.info(f"START - {message}")
                return_status = func(*args, **kwargs)
                logger.info(f"COMPLETE - {message}")
                return return_status
            except Exception as e:
                custom_exception_log(e, logger, message)
                raise

        return wrapper

    return decorator


def custom_exception_log(e, logger, message):
    """This function is custom_exception_log"""
    # update_log_data(SEQ_NBR,proc_name,notebook_name,'FAILED')
    logger.error(f"FAILED - {message} + {e}")
    raise


def get_python_logger(
    log_filename,
    source,
    log_level="DEBUG",
    log_fmt="%(asctime)s:%(msecs)03d - %(name)s - [%(levelname)s] : %(message)s",
    date_fmt="%F %A %T",
):
    logger = logging.getLogger(source)
    level = getattr(logging, log_level.upper(), None)
    if level is not None:
        logger.setLevel(level)
    else:
        print("Invalid log level")
    log_file_handler = logging.FileHandler(log_filename, mode="a")
    log_formatter = logging.Formatter(fmt=log_fmt, datefmt=date_fmt)
    log_file_handler.setFormatter(log_formatter)
    logger.addHandler(log_file_handler)
    logger.info(f"Logger Created for {source} process")
    return logger
```

---

## use in notebook for logging messages:

```python
logger = NotebookLogger().get_notebook_logger()
```

```python
try:
    # Main code here
    pass
except Exception as e:
    logger.error(f"Exception while attempting to get path: {e}")
```

```python
logger.info("START - Read config file for parameters")
```
