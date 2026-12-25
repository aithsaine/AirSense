
from airflow.models import BaseOperator
from airflow.exceptions import AirflowException

import subprocess
import os


class MLflowTrainingOperator(BaseOperator):

    template_fields = ("model_name",)

    def __init__(
        self,
        model_name: str,
        **kwargs
    ):
        super().__init__(**kwargs)
        self.model_name = model_name

    def execute(self, context):

        self.log.info(
            "Starting ML training: %s",
            self.model_name
        )

        env = os.environ.copy()

        env["MODEL_NAME"] = self.model_name

        command = [
            "python",
            "-m",
            "ml.train"
        ]

        try:
            result = subprocess.run(
                command,
                cwd="/opt/airflow",
                env=env,
                capture_output=True,
                text=True,
                check=True
            )

            self.log.info(
                "Training output:\n%s",
                result.stdout
            )

            self.log.info(
                "Training completed successfully."
            )

            return result.stdout

        except subprocess.CalledProcessError as error:

            self.log.error(
                "Training failed:\n%s",
                error.stderr
            )

            raise AirflowException(
                f"ML training failed for {self.model_name}"
            )
