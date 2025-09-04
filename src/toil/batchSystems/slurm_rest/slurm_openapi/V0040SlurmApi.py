import math, json
from pprint import pformat
from .abstractSlurmApi import JobDescription, JobSubmissionDesc, PartitionDescription, AbstractSlurmApi

from toil.batchSystems.slurm_rest.slurm_openapi.v0_0_40.exceptions import NotFoundException, ServiceException

from toil.batchSystems.slurm_rest.slurm_openapi.v0_0_40.configuration import Configuration
from toil.batchSystems.slurm_rest.slurm_openapi.v0_0_40 import ApiClient
from toil.batchSystems.slurm_rest.slurm_openapi.v0_0_40.api.slurm_api import SlurmApi
from toil.batchSystems.slurm_rest.slurm_openapi.v0_0_40.api.slurmdb_api import SlurmdbApi



from toil.batchSystems.slurm_rest.slurm_openapi.v0_0_40.rest import ApiException
from toil.batchSystems.slurm_rest.slurm_openapi.v0_0_40.exceptions import UnprocessableEntityException

# get job_info
from .v0_0_40.models.v0040_job_info import V0040JobInfo
from .v0_0_40.models.v0040_job import V0040Job

# submitjob
from .v0_0_40.models.v0040_job_submit_req import V0040JobSubmitReq
from .v0_0_40.models.v0040_job_desc_msg import V0040JobDescMsg
from .v0_0_40.models.v0040_uint16_no_val import V0040Uint16NoVal
from .v0_0_40.models.v0040_uint64_no_val import V0040Uint64NoVal

from .abstractSlurmApi import InsufficientResources

# Temporary

import logging
from toil.statsAndLogging import TRACE
logger = logging.getLogger(__name__)

class V0040SlurmApi(AbstractSlurmApi):
    name: str = "V0040"

    def __init__(self, base_url: str, slurm_rest_user_token, slurm_rest_user_name):
        super().__init__(base_url=base_url, slurm_rest_user_name=slurm_rest_user_name, slurm_rest_user_token=slurm_rest_user_token)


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
        job_description = JobDescription()
        slurmct_jobs[batch_job_id] = job_description
        try:
            with ApiClient(configuration=configuration) as api_client:
                api_resp = SlurmApi(api_client=api_client).slurm_v0040_get_job(job_id=str(batch_job_id))
        except NotFoundException:
            # This Exeption can be thrown if the job_id is not known. This can happen with older and new jobs and is expected
            logger.log(TRACE, "job_id not found in  slurmctl")
            return

        # Slurm(s) job_id is not unique. Filter via toil_id additionally to make a case where it is found multiple times less likely
        job_name = self._get_slurm_job_name(job_id=job_id)
        jobs = filter(lambda job: job.name != None and job.name.endswith(job_name), api_resp.jobs)
        if api_resp.jobs == None: return # Job not known. This is okay        
        job: V0040JobInfo = next(jobs, None) # type: ignore
        if job == None: return # Job not known. This is okay
        if next(jobs, None) != None: raise RuntimeError("FIXME - slurm_id is not unique.") # This should not happen!

        # get state token if available
        if job.job_state != None and len(job.job_state) > 0:
            job_description.current_state = job.job_state[0]

        # get derived exit code (more strict than the slurm-cli version)
        if job.derived_exit_code != None and job.derived_exit_code.return_code != None and job.derived_exit_code.return_code.number != None:
            return_code = job.derived_exit_code.return_code
            if return_code.set:
                job_description.derived_exit_code = return_code.number



    async def _get_jobs_api_slurmdb(self, configuration: Configuration, job_id, batch_job_id, slurmdb_jobs: dict):
        job_description = JobDescription()
        slurmdb_jobs[batch_job_id] = job_description

        try:
            with ApiClient(configuration=configuration) as api_client:
                api_resp = SlurmdbApi(api_client=api_client).slurmdb_v0040_get_job(job_id=str(batch_job_id))
        except NotFoundException:
            # This Exeption can be thrown if the job_id is not known. This can happen with older and new jobs and is expected
            logger.log(TRACE, "job_id not found in  slurmctl")
            return

        # Slurm(s) job_id is not unique. Filter via toil_id additionally to make a case where it is found multiple times less likely
        job_name = self._get_slurm_job_name(job_id=job_id)
        jobs = filter(lambda job: job.name != None and job.name.endswith(job_name), api_resp.jobs)
        job: V0040Job = next(jobs, None) # type: ignore
        if job == None: return # Job not known. This is okay
        if next(jobs, None) != None: raise RuntimeError("FIXME - slurm_id is not unique.") # This should not happen!

        # get time elapsed if available
        if job.time != None and job.time.elapsed != None:
            job_description.time_elapsed = job.time.elapsed

        # get state token if available
        if job.state != None and job.state.current != None and len(job.state.current) > 0:
            job_description.current_state = job.state.current[0]

        # get derived exit code (more strict than the slurm-cli version)
        if job.derived_exit_code != None and job.derived_exit_code.return_code != None and job.derived_exit_code.return_code.number != None:
            return_code = job.derived_exit_code.return_code
            if return_code.set:
                job_description.derived_exit_code = return_code.number

    def _cancel_job(self, configuration: Configuration, batch_job_id: str):
        with ApiClient(configuration=configuration) as api_client:
            api_resp = SlurmApi(api_client=api_client).slurm_v0040_delete_job(job_id=str(batch_job_id))




    def _submit_job(self, configuration: Configuration, job_desc: JobSubmissionDesc, job_wrap_script: str, environment: list[str]):
        slurm_job_name = self._get_slurm_job_name(job_desc.job_id, job_desc.job_name)
        gres_string = self._generate_gres_string(job_description=job_desc)

        job_sumbit_request = V0040JobSubmitReq(
            jobs=[
                V0040JobDescMsg(
                    environment=environment,
                    name=slurm_job_name,
                    script=job_wrap_script,
                    tres_per_job=gres_string,


                    minimum_cpus=math.ceil(job_desc.cpu),
                    memory_per_node=V0040Uint64NoVal(
                        set=True,
                        number=math.ceil(job_desc.memory)
                    ),


                    # Setup toil-warning signal
                    kill_warning_delay=V0040Uint16NoVal(
                        set=True,
                        number=30
                        ),
                    kill_warning_flags=["BATCH_JOB"],
                    kill_warning_signal="INT",

                    standard_output=job_desc.stdout_file,
                    standard_error=job_desc.stderr_file,
                    current_working_directory="/data"
                )
            ]
        )
        try:
            with ApiClient(configuration=configuration) as api_client:
                response = SlurmApi(api_client=api_client).slurm_v0040_post_job_submit(v0040_job_submit_req=job_sumbit_request)
        except ServiceException as service_exception:
            try:
                if service_exception.body != None:
                    error_response = json.loads(service_exception.body)
                    errors = error_response.get('errors', [])
                    if len(errors) == 1:
                        if errors[0]['error_number'] == 2014:
                            # Requested node configuration is not available
                            raise InsufficientResources(
                                "Requested node configuration is not available.\n" + \
                                "----------------------------------------------\n" + \
                                f"{pformat(job_desc)}"
                                )
                raise service_exception
            except Exception as e:
                raise e

        return response.job_id


    
    def _get_partitions(self, configuration: Configuration):
        with ApiClient(configuration=configuration) as api_client:
            partition_info = SlurmApi(api_client=api_client).slurm_v0040_get_partitions()
        partition_summary = dict()

        for partition in partition_info.partitions:

            if partition.name == None:
                logger.warning("Skipped Slurm partition without name")
                continue
            name = partition.name

            priority = 0
            if partition.priority != None and partition.priority.tier != None:
                priority = partition.priority.tier

            time_limit = math.inf
            if partition.maximums != None and (_time_limit := partition.maximums.time) != None:
                if _time_limit.set and not _time_limit.infinite and _time_limit.number != None:
                    time_limit = float(_time_limit.number)
                if _time_limit.set and _time_limit.infinite:
                    time_limit = math.inf

            cpus = None
            if partition.maximums != None and (_cpu := partition.maximums.cpus_per_node) != None:
                if _cpu.set and _cpu.number != None:
                    cpus = float(_cpu.number)
                if _cpu.set and _cpu.infinite:
                    cpus = math.inf
            
            memory = None
            if partition.maximums != None and (_mem := partition.maximums.partition_memory_per_node) != None:
                if _mem.set and _mem.number != None:
                    memory = float(_mem.number)
                if _mem.set and _mem.infinite:
                    memory = math.inf

            partition_summary[name] = PartitionDescription(
                partition_name = name,
                time_limit = time_limit,
                priority = priority,
                node_memory_total=memory,
                node_core_count=cpus
            )
        return partition_summary
    
    def _get_partition_via_nodes(self, configuration: Configuration) -> dict[str, list[PartitionDescription]]:
        with ApiClient(configuration=configuration) as api_client:
            node_info = SlurmApi(api_client=api_client).slurm_v0040_get_nodes()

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


