from job_framework.testing import ContractTests

from job_framework.example import job


class TestContract(ContractTests):
    job = job
