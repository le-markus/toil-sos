# Copyright (c) 2016 Duke Center for Genomic and Computational Biology
#
# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# You may obtain a copy of the License at
#
#     http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.
import logging
from os import getenv
import random, math
from argparse import SUPPRESS, ArgumentParser, _ArgumentGroup
from typing import Generator, TypeVar

from toil.batchSystems.abstractBatchSystem import *
from toil.batchSystems.abstractBatchSystem import (
    EXIT_STATUS_UNAVAILABLE_VALUE,
    BatchJobExitReason,
    InsufficientSystemResources,
)
from toil.batchSystems.abstractGridEngineBatchSystem import (
    AbstractGridEngineBatchSystem,
)
from toil.batchSystems.options import OptionSetter
from toil.batchSystems.slurm_rest.slurm_openapi.abstractSlurmApi import PartitionDescription
from toil.bus import get_job_kind
from toil.common import Config
from toil.job import JobDescription, Requirer
from toil.statsAndLogging import TRACE
from toil.realtimeLogger import RealtimeLogger

from toil.batchSystems.slurm_rest.slurm_openapi import get_slurm_api_versions_available, get_slurm_api, AbstractSlurmApi, JobSubmissionDesc

logger = logging.getLogger(__name__)

# We have a complete list of Slurm states. States not in one of these aren't
# allowed. See <https://slurm.schedmd.com/squeue.html#SECTION_JOB-STATE-CODES>

# If a job is in one of these states, Slurm can't run it anymore.
# We don't include states where the job is held or paused here;
# those mean it could run and needs to wait for someone to un-hold
# it, so Toil should wait for it.
#
# We map from each terminal state to the Toil-ontology exit reason.
TERMINAL_STATES: dict[str, BatchJobExitReason] = {
    "BOOT_FAIL": BatchJobExitReason.LOST,
    "CANCELLED": BatchJobExitReason.KILLED,
    "COMPLETED": BatchJobExitReason.FINISHED,
    "DEADLINE": BatchJobExitReason.KILLED,
    "FAILED": BatchJobExitReason.FAILED,
    "NODE_FAIL": BatchJobExitReason.LOST,
    "OUT_OF_MEMORY": BatchJobExitReason.MEMLIMIT,
    "PREEMPTED": BatchJobExitReason.KILLED,
    "REVOKED": BatchJobExitReason.KILLED,
    "SPECIAL_EXIT": BatchJobExitReason.FAILED,
    "TIMEOUT": BatchJobExitReason.KILLED,
}

# If a job is in one of these states, it might eventually move to a different
# state.
NONTERMINAL_STATES: set[str] = {
    "CONFIGURING",
    "COMPLETING",
    "PENDING",
    "RUNNING",
    "RESV_DEL_HOLD",
    "REQUEUE_FED",
    "REQUEUE_HOLD",
    "REQUEUED",
    "RESIZING",
    "SIGNALING",
    "STAGE_OUT",
    "STOPPED",
    "SUSPENDED",
}

class SlurmBatchSystemRest(AbstractGridEngineBatchSystem):

        
    class PartitionSet:
        """
        Set of available partitions detected on the slurm batch system
        """
        all_partitions: dict[str, PartitionDescription]

        def __init__(self, rest_api: AbstractSlurmApi) -> None:
            self.rest_api = rest_api
            self.all_partitions = self.rest_api.get_partition()


        def get_partition(self, time_limit: float | None, cpus: int, gpus: int = 0) -> str | None:
            """
            Get the partition name to use for a job with the given time limit.

            :param time_limit: Time limit in seconds.
            :param gpus: number of required gpus per node
            """

            partition_candidates = {name: 1 for name in self.all_partitions}
            
            # TODO Filter to allowed partitions
            # ???? option to Filter partitions where nodecoutn < 0.25 quantile to avoid scheduling on pot. testbeds

            # Filter Partitions for job requirement
            for partition_name in partition_candidates:
                partition = self.all_partitions[partition_name]
                gres = partition.gres

                if gpus > 0:
                    # If gpu could not be found
                    if gres == None or (gpu := gres.get("gpu", None)) == None:
                        partition_candidates[partition_name] = 0
                    
                    # if not sufficient gpus coud be found
                    if gres == None or (gpu := gres.get("gpu", True)) or gpu == None or gpu.number < gpus: # type: ignore
                        partition_candidates[partition_name] = 0

                # if nodes do not have sufficient cores
                if partition.node_core_count != None and partition.node_core_count < cpus:
                    partition_candidates[partition_name] = 0


            # TODO +2^100 Prefer partitions that can support the set time limit
            # if partition.time_limit < 

            
            # -2^1 - avoid using partitions that have gres to avoid locking resources we do not use
            for partition_name in partition_candidates:
                gres = self.all_partitions[partition_name].gres
                if gres == None: continue
                if (gpus > 0 and any(True for g in gres.keys() if g != "gpu")) or len(gres.keys()) > 0:
                    partition_candidates[partition_name] -= 2
                

            # filter to best fitting candidates
            max_prio = max(partition_candidates.values(), default=0)
            partition_candidates_fitting = [name for name, prio in partition_candidates.items() if prio >= max_prio]

            if len(partition_candidates_fitting) == 0:
                logger.error("Could not find fitting partition.")
                raise RuntimeError("Could not find fitting partition")
            

            
            return random.choice(partition_candidates_fitting)



    class GridEngineThread(AbstractGridEngineBatchSystem.GridEngineThread):
        # Our boss is always the enclosing class
        #boss: SlurmBatchSystemRest

        def getRunningJobIDs(self) -> dict[int, int]:
            """
            Return dictionary with JobIDs and number of elapsed seconds
            """
            self.getRunningJobIDs

            job_ids: list[tuple[str, str]] = [ (job_id, batchJobID)
                for job_id in self.runningJobs
                if (batchJobID := self.getBatchSystemID(job_id, default=False))
            ]
            
            return {int(job_desc.batch_job_id): int(job_desc.time_elapsed)
                for job_desc in self.boss.rest_api.get_job_details(job_ids).values() if
                job_desc.batch_job_id != None and job_desc.time_elapsed != None
            }

        def get_single_log_env(self) -> dict:
            logging_adress_key = f"{RealtimeLogger.envPrefix}ADDRESS"
            logging_level_key = f"{RealtimeLogger.envPrefix}LEVEL"
            logging_adress = getenv(logging_adress_key)
            logging_level = getenv(logging_level_key)
            return {
                logging_adress_key: logging_adress,
                logging_level_key: logging_level
            }


        def killJob(self, job_id: int) -> None:
            # scancel
            batch_job_id = self.getBatchSystemID(job_id, None)
            if batch_job_id != None:
                self.boss.rest_api.cancel_job(job_id=job_id, batch_job_id=batch_job_id)

        def prepareSubmission(
            self,
            cpu: int,
            memory: int,
            jobID: int,
            command: str,
            jobName: str,
            job_environment: dict[str, str] | None = None,
            gpus: int | None = None,
        ) -> list[str]:
            
            # Convert bytes to Mb
            memory = math.ceil(memory / (2 ** 20))
            
            # Make sure to use exec so we can get Slurm's signals in the Toil
            # worker instead of having an intervening Bash
            environment = dict()
            environment.update(self.boss.environment)
            if job_environment:
                environment.update(job_environment)
            environment.update(self.boss.environment_logger)

            if not self.boss.config.slurm_rest_real_time_logger_disabled: # type: ignore
                environment.update(self.get_single_log_env())

            node_env: None | str = self.boss.config.slurm_rest_node_env # type: ignore

            # Add likely default path for executeables
            environment["PATH"] = environment.get("PATH", "") + ":" + "/usr/bin"

            
            time_limit = 0 # TODO add time limit
            if gpus == None: gpus = 0
            partition = self.boss.partitions.get_partition(time_limit=time_limit, gpus=gpus, cpus=cpu)
            
            rest_sub_args: JobSubmissionDesc = JobSubmissionDesc(
                job_id = str(jobID),
                job_name=jobName,
                node_env=node_env,

                partition=partition,
                cpu=cpu,
                memory=memory,
                command=command,
                environment = environment if environment != None else dict(),
                gpus = gpus,
                enable_exit_warning=True
            )

            return rest_sub_args

        def submitJob(self, subLine: list[str]) -> int:
            try:
                subLine: JobSubmissionDesc = subLine # type: ignore
                job_id = self.boss.rest_api.submit_job(subLine)

                # Workaround to mimik regular cmd-line calling style error
                if type(job_id) != int: raise RuntimeError("Could not submit job")

                logger.debug("sbatch submitted job %d", job_id)

                return job_id
            except RuntimeError as e:
                logger.error(f"submit_job command failed with error: {e}")
                raise e

        def coalesce_job_exit_codes(
            self, batch_job_id_list: list[str]
        ) -> list[int | tuple[int, BatchJobExitReason | None] | None]:
            """
            Collect all job exit codes in a single call.
            :param batch_job_id_list: list of Job ID strings, where each string has the form
            "<job>[.<task>]".
            :return: list of job exit codes or exit code, exit reason pairs associated with the list of job IDs.
            """
            logger.log(
                TRACE, "Getting exit codes for slurm jobs: %s", batch_job_id_list
            )
            # Convert batch_job_id_list to list of integer job IDs.
            batch_job_ids = [str(id.split(".")[0]) for id in batch_job_id_list]

            # SLURM job_id is not unique ;(
            # Add toil-id to decrese likelyhood of accidental match
            job_ids = [ (job_id, batch_job_id)
                for batch_job_id in batch_job_ids
                if (job_id := self.getToilID(batch_job_id, default=False))
            ]

            status_dict = self.boss.rest_api.get_job_details(job_ids)
            exit_codes: Generator[tuple[str | None, int | None]] = (
                (status_dict[batch_job_id].current_state,
                    status_dict[batch_job_id].derived_exit_code) 
                for batch_job_id in batch_job_id_list
            )
            return [self._get_job_return_code(job) for job in exit_codes]


        def getJobExitCode(
            self, batchJobID: str
        ) -> int | tuple[int, BatchJobExitReason | None] | None:
            """
            Get job exit code for given batch job ID.
            :param batchJobID: string of the form "<job>[.<task>]".
            :return: integer job exit code.
            """
            result = self.coalesce_job_exit_codes([batchJobID])
            return result.pop() if len(result) < 0 else None

        def _get_job_return_code(
            self, status: tuple[str | None, int | None]
        ) -> int | tuple[int, BatchJobExitReason | None] | None:
            """
            Given a Slurm return code, status pair, summarize them into a Toil return code, exit reason pair.

            The return code may have already been OR'd with the 128-offset
            Slurm-reported signal.

            Slurm will report return codes of 0 even if jobs time out instead
            of succeeding:

                2093597|TIMEOUT|0:0
                2093597.batch|CANCELLED|0:15

            So we guarantee here that, if the Slurm status string is not a
            successful one as defined in
            <https://slurm.schedmd.com/squeue.html#SECTION_JOB-STATE-CODES>, we
            will not return a successful return code.

            Helper function for `getJobExitCode` and `coalesce_job_exit_codes`.
            :param status: tuple containing the job's state and it's return code from Slurm.
            :return: the job's return code for Toil if it's completed, otherwise None.
            """
            state, rc = status

            if state not in TERMINAL_STATES:
                # Don't treat the job as exited yet
                return None

            exit_reason = TERMINAL_STATES[state]

            if exit_reason == BatchJobExitReason.FINISHED:
                # The only state that should produce a 0 ever is COMPLETED. So
                # if the job is COMPLETED and the exit reason is thus FINISHED,
                # pass along the code it has.
                return (rc, exit_reason)  # type: ignore[return-value] # mypy doesn't understand enums well

            if rc == 0:
                # The job claims to be in a state other than COMPLETED, but
                # also to have not encountered a problem. Say the exit status
                # is unavailable.
                return (EXIT_STATUS_UNAVAILABLE_VALUE, exit_reason)

            # If the code is nonzero, pass it along.
            return (rc, exit_reason)  # type: ignore[return-value] # mypy doesn't understand enums well


    def __init__(
        self, config: Config, maxCores: float, maxMemory: float, maxDisk: float
    ) -> None:
        super().__init__(config, maxCores, maxMemory, maxDisk)

        self.max_memory = maxMemory,
        self.max_cores = maxCores,
        self.max_disk = maxDisk

        slurm_rest_api_version = config.slurm_rest_api_version  # type: ignore
        slurm_rest_api_endpoint = config.slurm_rest_api_endpoint  # type: ignore
        
        slurm_rest_user_name = config.slurm_rest_user_name  # type: ignore 
        slurm_rest_user_token = config.slurm_rest_user_token  # type: ignore
        

        # todo add case not set (None)
        if slurm_rest_user_token == None:
            raise RuntimeError("To use Slurm REST api you need to set the slurm_rest_user_token. (E.g. via command line args) ")

        self.rest_api = get_slurm_api(slurm_rest_api_version)(
            base_url=slurm_rest_api_endpoint,
            slurm_rest_user_name=slurm_rest_user_name,
            slurm_rest_user_token=slurm_rest_user_token
        )
        
        self.partitions = SlurmBatchSystemRest.PartitionSet(rest_api=self.rest_api)

        setattr(self.__class__, "boss", self)    

        self.environment_logger = dict()


    # Override issuing jobs so we can check if we need to use Slurm's magic
    # whole-node-memory feature.
    def issueBatchJob(
        self,
        command: str,
        job_desc: JobDescription,
        job_environment: dict[str, str] | None = None,
    ) -> int:
        # Avoid submitting internal jobs to the batch queue, handle locally
        local_id = self.handleLocalJob(command, job_desc)
        if local_id is not None:
            return local_id
        else:
            self.check_resource_request(job_desc)
            gpus = self.count_needed_gpus(job_desc)
            jobID = self.getNextJobID()
            self.currentJobs.add(jobID)

            # Check allowed memory and core count
            if job_desc.memory > self.config.maxMemory:
                logger.warning(f"Requested more memory than allowed. Limitted to allowed")
                job_desc.memory = self.config.maxMemory
            
            if job_desc.cores > self.config.maxCores:
                job_desc.cores = self.config.maxCores
                logger.warning(f"Requested more cores than allowed. Limitted to allowed")


            if "memory" not in job_desc.requirements and self.config.slurm_default_all_mem:  # type: ignore[attr-defined]
                # The job doesn't have its own memory requirement, and we are
                # defaulting to whole node memory. Use Slurm's 0-memory sentinel.
                memory = 0
            else:
                # Use the memory actually on the job, or the Toil default memory
                memory = job_desc.memory


            self.newJobsQueue.put(
                (
                    jobID,
                    job_desc.cores,
                    memory,
                    command,
                    get_job_kind(job_desc.get_names()),
                    job_environment,
                    gpus,
                )
            )
            logger.debug(
                "Issued the job command: %s with job id: %s and job name %s",
                command,
                str(jobID),
                get_job_kind(job_desc.get_names()),
            )
        return jobID

    def _check_accelerator_request(self, requirer: Requirer) -> None:
        for accelerator in requirer.accelerators:
            if accelerator["kind"] != "gpu":
                raise InsufficientSystemResources(
                    requirer,
                    "accelerators",
                    details=[
                        f"The accelerator {accelerator} could not be provided"
                        "The Toil Slurm batch system only supports gpu accelerators at the moment."
                    ],
                )

    ###
    ### The interface for SLURM
    ###

    # `scontrol show config` can get us the slurm config, and there are values
    # SchedulerTimeSlice and AcctGatherNodeFreq in there, but
    # SchedulerTimeSlice is for time-sharing preemtion and AcctGatherNodeFreq
    # is for reporting resource statistics (and can be 0). Slurm does not
    # actually seem to have a scheduling granularity or tick rate. So we don't
    # implement getWaitDuration().

    @classmethod
    def add_options(cls, parser: ArgumentParser | _ArgumentGroup) -> None:

        # Slurm Rest Authentication Configuration
        parser.add_argument(
            "--slurmRestApiVersion",
            dest="slurm_rest_api_version",
            default="V0040",
            env_var="TOIL_SLURMREST_API_VERSION",
            help=f"Set the slurm-rest-api version you want to use. Currently supported:\n {get_slurm_api_versions_available()}"
        )

        parser.add_argument(
            "--slurmRestApiEndpoint",
            dest="slurm_rest_api_endpoint",
            default="http://localhost:6820",
            env_var="TOIL_SLURMREST_API_ENDPOINT",
            help=f"Set the slurm-rest-api endpoint. Per default this points to 'http://localhost:6820' \n \
            This default should work with the docker-compose setup example provided at TODO."
        )

        parser.add_argument(
            "--slurmRestUserName",
            dest="slurm_rest_user_name",
            default=None,
            env_var="TOIL_SLURMREST_USER_NAME",
            help="Set the user name used to authenticate with the slurm REST API. Optional with newer versions of the slurmrest API. \n \
            The username 'slurm' seems to be an often used default. Leaving the variable as 'None' does not set a username. This ONLY works this newer versions of slurm.\n \
            (TODO: there is planned support for setting this variable via WES"
        )

        parser.add_argument(
            "--slurmRestUserToken",
            dest="slurm_rest_user_token",
            default=None,
            env_var="TOIL_SLURMREST_USER_TOKEN",
            help="Set the user token used to authenticate with the slurm REEST API."
        )

        # Worker Configuration
        parser.add_argument(
            "--slurmRestSlurmNodePath",
            dest="slurm_rest_node_env",
            default=None,
            env_var="TOIL_SLURMREST_NODE_PATH",
            help="Directory will be added to the $PATH variable on the slurm worker. This can be used to run the remote worker from a different venv as the server."
        )

        # Partition Scheduling configuration


        # (optional) disable realtime logging
        parser.add_argument(
            "--disableRestSlurmRealTimeLogger",
            dest="slurm_rest_real_time_logger_disabled",
            env_var="TOIL_SLURMREST_REALTIME_LOGGER_DISABLED",
            help="If the variable is set, the realtime logger will be not set up."
        )

        # parser.add_argument(
        #     "--slurmTime",
        #     dest="slurm_time",
        #     type=parse_slurm_time,
        #     default=None,
        #     env_var="TOIL_SLURM_TIME",
        #     help="Slurm job time limit, in [DD-]HH:MM:SS format.",
        # )


    OptionType = TypeVar("OptionType")

    @classmethod
    def setOptions(cls, setOption: OptionSetter) -> None:
        setOption("slurm_rest_api_version")
        setOption("slurm_rest_api_endpoint")
        setOption("slurm_rest_user_name")
        setOption("slurm_rest_user_token")

        # Compute node related stuff
        setOption("slurm_rest_node_env")
        setOption("slurm_rest_real_time_logger_disabled")

        # setOption("slurm_time")
