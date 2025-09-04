from toil.batchSystems.slurm_rest.slurm_openapi.abstractSlurmApi import AbstractSlurmApi
from toil.batchSystems.slurm_rest.slurm_openapi.abstractSlurmApi import JobSubmissionDesc
from toil.batchSystems.slurm_rest.slurm_openapi.V0040SlurmApi import V0040SlurmApi
from toil.batchSystems.slurm_rest.slurm_openapi.V0037SlurmApi import V0037SlurmApi

from typing import Type

_slurm_rest_apis: list[Type[AbstractSlurmApi]] = [V0040SlurmApi, V0037SlurmApi]


def get_slurm_api(slurm_api_version: str)-> Type[AbstractSlurmApi]:
    slurm_api_dict = {slurm_rest_api.name: slurm_rest_api for slurm_rest_api in _slurm_rest_apis}
    slurm_api = slurm_api_dict.get(slurm_api_version, None)
    
    if slurm_api != None:
        return slurm_api
    else:
        print("Unsupported Slurm-REST-API-Version.")
        print(f"Available: {slurm_api_dict.keys()}")
        exit(-1)    
    
def get_slurm_api_versions_available():
    return [slurm_api.name for slurm_api in _slurm_rest_apis]

__all__ = ["get_slurm_api", "get_slurm_api_versions_available", "JobSubmissionDesc"]
