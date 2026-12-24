import logging
import subprocess
import sys

# Logging configuration set kar rahe hain
logging.basicConfig(
    filename="logs/pipeline.log",
    level=logging.INFO,
    format="%(asctime)s - %(levelname)s - %(message)s"
)

try:

    logging.info("Incremental Pipeline Started")

    # Existing incremental pipeline run kar rahe hain
    result = subprocess.run(
        [sys.executable, "ingestion/05_incremental_load.py"],
        capture_output=True,
        text=True,
        check=True
    )

    # Pipeline ka output log file mein save kar rahe hain
    logging.info(result.stdout.strip())

    logging.info("Pipeline Completed Successfully")

    print("Pipeline Successful!")

except subprocess.CalledProcessError as e:

    # Error ki information log file mein save kar rahe hain
    logging.error(e.stderr)

    print("Pipeline Failed! Check logs.")

    raise