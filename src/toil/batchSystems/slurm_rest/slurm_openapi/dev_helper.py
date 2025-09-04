#!/usr/bin/env python3
import os

if __name__ == '__main__':
    # Very basic way to get rest-api token on host
    base_url: str = "http://localhost:6820"
    script: str = '#!/bin/bash\n#SBATCH --job-name=my_job_name\n\n' \
            'echo "hi"\n'
    current_working_directory="/data"
    environment=environment=["PATH=/usr/bin/:/bin/"]
    
    ret = os.system("docker exec -it slurmctld scontrol token --uid 0 > token")
    assert(ret == 0)

    with open("./token", "r") as fp:
        token = fp.read()

    SLURM_USER_TOKEN = token[10:-1]
    SLURM_USER_NAME = "root"

    auth_dict = {
        "X-SLURM-USER-TOKEN": SLURM_USER_TOKEN,
        "X-SLURM-USER-NAME": SLURM_USER_NAME
    }

    import sys
    sys.path = ["/home/debian/toil-sos/src"] + sys.path

    #from toil.batchSystems.slurm_rest.slurm_openapi.V0041SlurmApi import V0041SlurmApi
    from toil.batchSystems.slurm_rest.slurm_openapi.V0040SlurmApi import V0040SlurmApi

    slurm_api = V0041SlurmApi(base_url=base_url, headers=auth_dict)

    import asyncio

    a = asyncio.run(slurm_api._get_jobs_detail_slurmdb(["100"]))

    breakpoint()


    # # submit job
    # slurm_api.(
    #     script=script,
    #     current_working_directory=current_working_directory,
    #     environment=environment
    # )
