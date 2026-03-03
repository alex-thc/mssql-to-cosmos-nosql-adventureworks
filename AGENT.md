To test SQLbatch driver Dsync configuration (replace placeholders and note that you can have several namespaces):
```
docker run --rm --entrypoint /simple -p 8080:8080 -v ./dsync-transform.yml:/transform.yml -v ./<CONFIG.YML>:/cfg.yml markadiom/dsynct-alx --log-level INFO --host-port 0.0.0.0:8080 sync --transform --dst-data-type DATA_TYPE_JSON_ID --namespace "<NAMESPACE1>" --namespace "<NAMESPACE2>" sqlbatch --config=cfg.yml /dev/null --log-json dsync-transform://transform.yml
```

Note that you need to observe the output for errors and warnings and for json output to ensure that it matches your expectations. Usually it's best to test one namespace at a time (the namespace that's defined in the SQLbatch config yaml).