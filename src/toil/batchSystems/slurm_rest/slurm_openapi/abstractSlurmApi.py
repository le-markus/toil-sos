import time, random, string
from pprint import pprint
import asyncio
from abc import ABC, abstractmethod
from dataclasses import dataclass, field
from enum import Enum

from pydantic import BaseModel


from toil.batchSystems.slurm_rest.slurm_openapi.v0_0_40 import Configuration as Config_v0040
from toil.batchSystems.slurm_rest.slurm_openapi.v0_0_37 import Configuration as Config_v0037



@dataclass
class JobSubmissionDesc:
    """
    Job submission args.
    TODO later on this should also suppprt multi-user settings
    """
    job_id: str
    command: str 
    job_name: str
    node_env: str | None

    partition: str | None = None
    cpu: int = 1
    memory: int = 100
    gpus: int | None = None

    environment:dict=field(default_factory=dict)
    enable_exit_warning: bool = False

    cmd_line_dev: list[str] = field(default_factory=list)
    stdout_file: str | None = None
    stderr_file: str | None = None

@dataclass
class JobDescription:
    batch_job_id: str | None = None
    job_id: str | None = None
    current_state: str | None = None
    derived_exit_code: int | None = None
    time_elapsed: float | None = None


class GresDescription(BaseModel, ABC):
    name: str
    number: int
    type: str | None = None
    no_consume: bool | None = None

    def __add__(self, x):
        if self.name != x.name: raise RuntimeError("Gres Resource parsing Error")
        if self.no_consume != x.no_consume: raise RuntimeError("Gres Resource parsing Error")
        if self.type != x.type: raise RuntimeError("Gres Resource parsing Error")
        return GresDescription(
            name=self.name,
            number=self.number + x.number,
            type=self.type,
            no_consume=self.no_consume
        )

class SlurmRestTransientException(Exception):
    pass
class SlurmRestFatalException(Exception):
    pass

class InsufficientResources(SlurmRestFatalException):
    pass
@dataclass
class PartitionDescription:
    partition_name: str | None = None
    time_limit: float | None = None
    priority: int | None = None
    node_memory_total: float | None = None
    node_core_count: float | None = None
    gres: dict[str, GresDescription] | None = None
    nodes_description: list[object] | None = None
    num_nodes: int | None = None



class Configuration(Config_v0040, Config_v0037):
    pass




import logging
from toil.statsAndLogging import TRACE
logger = logging.getLogger(__name__)

class AbstractSlurmApi(ABC):
    name: str = ""

    def __init__(self, base_url: str, slurm_rest_user_token: str| None, slurm_rest_user_name: str|None):
        # Generate seed to reduce less likelyhood
        self.toil_start_seed = str(int(time.time())) + ''.join(random.SystemRandom().choice(string.ascii_uppercase + string.digits) for _ in range(5))

        
        self._base_url = base_url

        # Setup (Single Client)
        if slurm_rest_user_token != None:
            logger.info("SLURM REST - singlue user mode")
            self._single_user_mode = True
            self._slurm_rest_user_token = slurm_rest_user_token
            self._slurm_rest_user_name = slurm_rest_user_name
        else:
             # This is not implemented yet.
             self._single_user_mode = False


    @abstractmethod
    def _get_client_config(self, base_url: str, slurm_rest_user_token: str, slurm_rest_user_name: str | None, access_token: str | None) -> Configuration:
        ...
    @abstractmethod
    def _submit_job(self, api_client, job_desc: JobSubmissionDesc, job_wrap_script: str, environment: list[str]):
        ...
    @abstractmethod
    def _cancel_job(self, configuration: Configuration, batch_job_id: str):
        ...
    @abstractmethod
    async def _get_jobs_api_slurm(self, configuration: Configuration, job_id, batch_job_id, slurmct_jobs: dict):
        ...
    @abstractmethod
    async def _get_jobs_api_slurmdb(self, configuration: Configuration, job_id, batch_job_id, slurmdb_jobs: dict):
        ...
    @abstractmethod
    def _get_partitions(self, configuration) -> dict[str, PartitionDescription]:
        ...
    @abstractmethod
    def _get_partition_via_nodes(self, configuration) -> dict[str, list[PartitionDescription]]:
        ...

    def _get_api_config(self, job_id) -> Configuration:
        if self._single_user_mode:
            config = self._get_client_config(base_url=self._base_url, slurm_rest_user_token=self._slurm_rest_user_token, slurm_rest_user_name=self._slurm_rest_user_name, access_token=None)
        else:
            raise NotImplementedError()

        return config

    @staticmethod
    def _parse_gres_string(gres: str) -> dict[str, GresDescription]:

        gres_dict = dict()
        if len(gres) == 0: return gres_dict
        
        for gres in gres.split(","):
            gres_split = gres.split(":")
            gres_name = gres_split[0]
            gres_count_str = gres_split[-1]
            letters = ("", "K", "M", "G", "T", "P")
            if (l:=gres_count_str[-1]) in letters:
                gres_number = int(gres_count_str[:-1]) * 2 ** (letters.index(l) * 10)
            else:
                gres_number = int(gres_count_str)
            gres_no_consume: bool = "no_consume" == gres_split[-2]
            gres_type_list = gres_split[1:len(gres_split) - 1 - (gres_no_consume)]
            
            for i in range(len(gres_type_list)+1):
                gres_type_str = ":".join([gres_name] + gres_type_list[:i])
                
                gres_description = GresDescription(
                    name=gres_name,
                    number=gres_number,
                    type=gres_type_str,
                    no_consume=gres_no_consume
                )
                if not gres_type_str is (gress_current := gres_dict.setdefault(gres_type_str, gres_description)):
                    gress_current += gres_description
            
        return gres_dict
        
    @staticmethod
    def _generate_gres_string(job_description: JobSubmissionDesc):
        gres_list = []
        if job_description.gpus != None:# and job_description.gpus != 0:
            if isinstance(job_description.gpus, int):
                gres_list+= [f"gpu:{job_description.gpus}"]
            else:
                raise RuntimeError(f"Expected int, got {type(job_description.gpus)}")
            
        return ",".join(gres_list)
    


    @classmethod
    def _generate_flags_list(cls, job_description: JobSubmissionDesc) -> list[str]:
        flags = []
        
        flags += [f"--gres={cls._generate_gres_string(job_description=job_description)}"]
        return flags
    

    def _get_slurm_job_name(self, job_id, job_name=""):
        return f"{job_name}_toil_job_{job_id}_{self.toil_start_seed}"
    
    def submit_job(self, job_desc: JobSubmissionDesc):
        configuration = self._get_api_config(job_desc.job_id)

        job_wrap_script = f"#!/usr/bin/env bash \n"
        job_wrap_script += f"source {job_desc.node_env}/bin/activate \n" if job_desc.node_env != None else ""
        job_wrap_script += f"exec {job_desc.command} \n"
        

        environment = [f"{x}={y}" for x,y in job_desc.environment.items()]
        response = self._submit_job(configuration, job_desc, job_wrap_script=job_wrap_script, environment=environment)

        return response

    def cancel_job(self, job_id, batch_job_id):
        configuration: Configuration = self._get_api_config(job_id)
        # TODO remove following
        if not isinstance(job_id, str): raise RuntimeError()
        self._cancel_job(configuration, batch_job_id)


    def get_job_details(self, ids: list[tuple[str, str]]):
        """
        Derived from src/toil/batchSystem/slurm.py - _get_job_details
        Helper function for `getJobExitCode` and `coalesce_job_exit_codes`.
        Fetch job details from Slurm's accounting system or job control system.
        :param job_id_list: list of integer Job IDs.
        :return: dict of job statuses, where key is the integer job ID, and value is a tuple
        containing the job's state and exit code.
        """
        if len(ids) == 0: return dict()
        
        # Request all awaylable information from the api
        slurmct_jobs: dict[str, JobDescription] = dict()
        slurmdb_jobs: dict[str, JobDescription] = dict()

        api_configuration = dict()
        for job_id, _ in ids:
            if job_id not in api_configuration: api_configuration[job_id] = self._get_api_config(job_id)
        
        async_jobs = list()

        for job_id, batch_job_id in ids:
            async_jobs.append(self._get_jobs_api_slurm(api_configuration[job_id], job_id, batch_job_id, slurmct_jobs))
            async_jobs.append(self._get_jobs_api_slurmdb(api_configuration[job_id], job_id, batch_job_id, slurmdb_jobs))

        async def _async_wrapper():
            await asyncio.gather(*async_jobs)

        asyncio.run(_async_wrapper())

        # Merge awaylable job details
        job_info: dict[str, JobDescription] = dict()
        for job_id, batch_job_id in ids:
            
            derived_exit_code = None
            derived_exit_code = i if (i := slurmct_jobs[batch_job_id].derived_exit_code) != None else derived_exit_code
            derived_exit_code = i if (i := slurmdb_jobs[batch_job_id].derived_exit_code) != None else derived_exit_code

            job_info[batch_job_id] = JobDescription(
                    batch_job_id=batch_job_id,
                    job_id=job_id, 
                    time_elapsed=
                        slurmdb_jobs[batch_job_id].time_elapsed or
                        0,
                    current_state=
                        slurmct_jobs[batch_job_id].current_state or
                        slurmdb_jobs[batch_job_id].current_state or
                        "PENDING",
                    derived_exit_code= derived_exit_code
                )

        return job_info



    def get_partition(self) -> dict[str, PartitionDescription]:
        # For multiuser this would need to wait for first job?
        configuration = self._get_api_config(job_id=None)
        partition_summary = dict()

        partitions_slurmdb = self._get_partitions(configuration)
        node_description = self._get_partition_via_nodes(configuration)

        for partition_name, node_description in node_description.items():
            
            # estimte across all nodes if not available in partition description
            # Use maximum of available resource across all nodes as estimate
            cpus = (description.node_core_count for description in node_description if description.node_core_count != None)
            cpus_slurmctld = max(cpus, default=None)

            memory = (description.node_memory_total for description in node_description if description.node_memory_total != None)
            memory_slurmctld = max(memory, default=None)
            
            partition_gres_dict: dict[str, GresDescription] = dict()
            
            for description in node_description:
                if description.gres == None: continue
                for gres_key, gres_description in description.gres.items():
                    if gres_key in partition_gres_dict:
                        partition_gres_dict[gres_key].number = max(partition_gres_dict[gres_key].number, gres_description.number)
                    else:
                        partition_gres_dict[gres_key] = gres_description

            partition_summary[partition_name] = PartitionDescription(
                partition_name=partition_name,
                priority=partitions_slurmdb[partition_name].priority,
                time_limit=partitions_slurmdb[partition_name].time_limit,
                node_core_count=cpus_slurmdb if (cpus_slurmdb := partitions_slurmdb[partition_name].node_core_count) else cpus_slurmctld,
                node_memory_total=memory_slurmdb if (memory_slurmdb := partitions_slurmdb[partition_name].node_memory_total) else memory_slurmctld,
                gres=partition_gres_dict,
                nodes_description=node_description,
                num_nodes=len(node_description)
            )
 

        return partition_summary
