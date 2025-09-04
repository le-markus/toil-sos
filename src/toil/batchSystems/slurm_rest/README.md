# TODO ;)


# Slurm REST_API



### Setup help
If you enccounter an error like the following and you are sure that you have setup the correct slurm host, this is probably due to the slurm version not supporting the slurm rest-version configured in toil. 
```
  File "?????, line 152, in from_response
    raise NotFoundException(http_resp=http_resp, body=body, data=data)
toil.batchSystems.slurm_rest.slurm_openapi.v0_0_40.exceptions.NotFoundException: (404)
Reason: NOT FOUND
```


## Support Version Matrix
The Slurm-Rest API is Versioned. `SCHEMD` provides a support matrix at [slurm documentation](https://slurm.schedmd.com/upgrades.html#openapi_changes) , where you can look up the relationship between slurm-, and the openapi-version.
You can set the used slurm API version with the parameter `--slurmRestApiVersion`. Currently all slurm versions, starting at `21.08` until `25.11` (not released as of writing) should be supported.

### Add support for additional slurm-rest-api versions
The implementation makes use of the `openapi-generator-cli` tool to generate the Python bindings. In combination with a lsp like `basedpyright`, this should make adding additional versions relatively easy, while also providing some assureances about its correctness. In the following we assume, that you want to add version `0.0.40` (already supported).

- __Get Openapi Specification openapi.json__

  You need to have a working slurm Setup with slurmrestd configured. A useful resource for this is (todo??). You can than get the Specification via e.g. `slurmrestd --generate-openapi-spec -d v0.0.40 > slurm-v0_0_40.json` or alternatively via the rest-api.

- __Generate Python bindings__

  This can be done very conveniently via the docker image of `openapi-generator-cli`. The implementation for `v0.0.37` and `v0.0.40` was generated using version `7.14`. For older Versions of the slurm-api, you may need to add `--skip-validate-spec`, for file ownership `-u $(id -u):$(id -g)` might be helpful.
  ```
  docker run --rm -v "${PWD}:/local" openapitools/openapi-generator-cli generate -i /local/slurm-21_08_openapi.json -g python -o /local/v0_0_40 --package-name toil.batchSystems.slurm_rest.slurm_openapi.v0_0_40 --skip-validate-spec
  ```
  Afterwards you need to move the to your version corresponding subfolder to the right location in the toil codebase.

- __Implement the Wrapper for the version__
  
  Probably the most convenient way to do is, is to copy another already implemented version, alter the Import, Classname AND the static variable name in the class.
  Alter the existing implementation to the extend required. You may need to overwrite additional methods from the AbstractSlurmRestApi class, though we consider this to be very unlikely.

- __Make it available in the command line__
  In the `.../slurm_rest/slurm_openapi/__ini__.py` file, add you Class to the list `_slurm_rest_apis`. This should make it available as an option. Make again sure, that you changed the name variable of your class accordingly.

> __Notes__
> - The Regex expression, checking the validity of warining signal sent to jobs by slurm might be buggy for older versions of the REST-API.
> - The used client configuration is tied to the `job_id`, which is without effect as of now. Please don't break this.
