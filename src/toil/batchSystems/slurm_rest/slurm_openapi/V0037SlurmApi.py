import asyncio, math
from typing import Any

from pydantic import ConfigDict, ValidationError

from toil.batchSystems.slurm_rest.slurm_openapi import JobSubmissionDesc

from .abstractSlurmApi import JobDescription, PartitionDescription

from toil.batchSystems.slurm_rest.slurm_openapi.v0_0_37.exceptions import NotFoundException

from toil.batchSystems.slurm_rest.slurm_openapi.v0_0_37.configuration import Configuration
from toil.batchSystems.slurm_rest.slurm_openapi.v0_0_37 import ApiClient
from toil.batchSystems.slurm_rest.slurm_openapi.v0_0_37.api.slurm_api import SlurmApi

from toil.batchSystems.slurm_rest.slurm_openapi.v0_0_37.exceptions import ServiceException

# get job_info
from .v0_0_37.models.v0037_job_response_properties import V0037JobResponseProperties
from .v0_0_37.models.dbv0037_job import Dbv0037Job

# job submission
from .v0_0_37.models.v0037_job_submission import V0037JobSubmission
from .v0_0_37.models.v0037_job_properties import V0037JobProperties

# Temporary
from pprint import pprint
from .abstractSlurmApi import AbstractSlurmApi
from .v0_0_37.models.dbv0037_job_het import Dbv0037JobHet

import logging
from toil.statsAndLogging import TRACE
logger = logging.getLogger(__name__)

class V0037SlurmApi(AbstractSlurmApi):
    name: str = "V0037"

    def __init__(self, base_url: str, slurm_rest_user_token, slurm_rest_user_name):
        super().__init__(base_url=base_url, slurm_rest_user_name=slurm_rest_user_name, slurm_rest_user_token=slurm_rest_user_token)

        # Setup workaround for potential job parsing problems in generated openapi
        Dbv0037JobHet.from_dict = lambda obj: None
        _fromdict = Dbv0037Job.from_dict
        def job_from_dict(obj):
            if obj == None: return obj
            obj["allocation_nodes"] = ""
            return _fromdict(obj)
        Dbv0037Job.from_dict = job_from_dict

        logger.warning("Slurm rest-api v0037. Does not support setting up a warning signal.")

    def _get_client_config(self, base_url: str, slurm_rest_user_token: str, slurm_rest_user_name: str | None, access_token: str | None) -> Configuration:

        api_key = dict()
        api_key["token"] = slurm_rest_user_token
        if slurm_rest_user_name != None: api_key['user']=slurm_rest_user_name

        configuration = Configuration(
            host = base_url,
            api_key=api_key,
            access_token=access_token,
            
        )
        configuration.verify_ssl = False
        return configuration
 
    async def _get_jobs_api_slurm(self, configuration: Configuration, job_id, batch_job_id, slurmct_jobs: dict):    
        # This is a stub
        # job_info may only on slurmdb information (information is delayed in slurmdb)
        job_description = JobDescription()
        slurmct_jobs[batch_job_id] = job_description



    async def _get_jobs_api_slurmdb(self, configuration: Configuration, job_id, batch_job_id, slurmdb_jobs: dict):
        job_description = JobDescription()
        slurmdb_jobs[batch_job_id] = job_description
        try:
            with ApiClient(configuration=configuration) as api_client:
                api_resp = SlurmApi(api_client=api_client).slurmdbd_get_job(job_id=int(batch_job_id))

        except ValidationError as e:
            # This Exeption can be thrown if the job_id is not known. This can happen with older and new jobs and is expected
            # It may also have other causes
            logger.log(TRACE, "job_id not found in  slurmdb")
            breakpoint()
            return

        # Slurm(s) job_id is not unique. Filter via toil_id additionally to make a case where it is found multiple times less likely
        if api_resp.jobs == None: return # Job not known. This is okay
        job_name = self._get_slurm_job_name(job_id=job_id)
        jobs = filter(lambda job: job.name != None and job.name.endswith(job_name), api_resp.jobs)
        job: Dbv0037Job = next(jobs, None) # type: ignore
        if job == None: return # Job not known. This is okay
        if next(jobs, None) != None: raise RuntimeError("FIXME - slurm_id is not unique.") # This should not happen!

        # get time elapsed if available
        if job.time != None and job.time.elapsed != None:
            job_description.time_elapsed = job.time.elapsed

        # get state token if available
        if job.state != None and job.state.current != None and len(job.state.current) > 0:
            job_description.current_state = job.state.current

        # get derived exit code
        if job.derived_exit_code != None and job.derived_exit_code != None and job.derived_exit_code.return_code != None:
            job_description.derived_exit_code = int(job.derived_exit_code.return_code)

    def _cancel_job(self, configuration: Configuration, batch_job_id: str):
        if not isinstance(batch_job_id, str): breakpoint()

        with ApiClient(configuration=configuration) as api_client:
            try:
            # toil monitors if this worked, so we don't need to do error handling
                api_resp = SlurmApi(api_client=api_client).slurmctld_cancel_job(job_id=str(batch_job_id))
            except ValidationError:

                # job might not have been scheduled at all
                logger.warning(f"Could not find job with {batch_job_id} when trying to cancel. Probably not scheduled")

    def _submit_job(self, configuration: Configuration, job_desc: JobSubmissionDesc, job_wrap_script: str, environment: list[str]):
        slurm_job_name = self._get_slurm_job_name(job_desc.job_id, job_desc.job_name)

        _environment = {variable[:(i := variable.find("="))]: variable[i+1:] for variable in environment}
        job_sumbit_request = V0037JobSubmission(
            script=job_wrap_script,
            

            job=V0037JobProperties(
                    environment=_environment,
                    name=slurm_job_name,
                    gres=self._generate_gres_string(job_description=job_desc),

                    minimum_cpus_per_node=math.ceil(job_desc.cpu),
                    memory_per_node=math.ceil(job_desc.memory),

                    # TODO
                    # Setup toil-warning signal
                    # signal="2@30",
                    # signal="B:2@30",

                    standard_output=job_desc.stdout_file,
                    standard_error=job_desc.stderr_file,
                    current_working_directory="/data"
                )
        )
        with ApiClient(configuration=configuration) as api_client:
            response = SlurmApi(api_client=api_client).slurmctld_submit_job(v0037_job_submission=job_sumbit_request)
        # TODO error handling
        return response.job_id
    

    def _get_partitions(self, configuration: Configuration):
        with ApiClient(configuration=configuration) as api_client:
            partition_info = SlurmApi(api_client=api_client).slurmctld_get_partitions()
        partition_summary = dict()

        if partition_info.partitions == None: return partition_summary

        for partition in partition_info.partitions:

            if partition.name == None:
                logger.warning("Skipped Slurm partition without name")
                continue
            name = partition.name

            priority = 0
            if partition.priority_tier != None:
                priority = partition.priority_tier

            time_limit = math.inf
            if partition.max_time_limit != None:
                time_limit = partition.max_time_limit

            cpus = None
            if partition.maximum_cpus_per_node != None:
                cpus = partition.maximum_cpus_per_node
            
            memory = None
            if partition.maximum_memory_per_node != None:
                memory = partition.maximum_memory_per_node

            partition_summary[name] = PartitionDescription(
                partition_name = name,
                time_limit = time_limit,
                priority = priority,
                node_memory_total=memory,
                node_core_count=cpus
            )
        return partition_summary
    
    def _get_partition_via_nodes(self, configuration: Configuration):
        with ApiClient(configuration=configuration) as api_client:
            node_info = SlurmApi(api_client=api_client).slurmctld_get_nodes()
        partition_summary = dict()

        if node_info.nodes == None: return partition_summary

        partition_summary: dict[str, list[PartitionDescription]] = dict()
        for node in node_info.nodes:
            if node.partitions == None: continue

            node_partition_desc = PartitionDescription(
                node_core_count=node.cpus,
                node_memory_total=node.real_memory,
                gres = self._parse_gres_string(node.gres) if node.gres != None else None
            )

            for partition_name in node.partitions:
                partition_summary.setdefault(partition_name, list()).append(
                    node_partition_desc
                )
        return partition_summary



