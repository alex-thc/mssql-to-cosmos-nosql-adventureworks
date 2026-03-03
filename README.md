Assuming you're using our k8s mssql cluster, you need to port foward it first:
```
kubectl port-forward -n mssql pod/mssql-0 1433:1433
```

Restore MSSQL from .bak or move sample database to Docker container into /var/opt/mssql/data/adventureworks/ and run 
```
sqlcmd -S 127.0.0.1,1433 -U sa -P 'mypassword' -i instawdb.sql
```

To run load gen:
```
python3 load_generator.py --server 127.0.0.1:1433 --database AdventureWorks --threads 4 --insert 50 --update 40 --delete 10 --duration 60 --user sa --password 'mypassword'
```

Need the ODBC driver for MSSQL: https://learn.microsoft.com/en-us/sql/connect/odbc/download-odbc-driver-for-sql-server?view=sql-server-ver17#download-for-linux-and-macos


Dsync command to /dev/null (skipping initial sync with --skip-initial-sync to test CDC ):
```
docker run --rm --network mynet--entrypoint /simple -p 8080:8080 \
       -v ./dsync-transform.yml:/transform.yml \
       -v ./dsync_nosql_adventureworks.yaml:/cfg.yml \
       markadiom/dsynct-alx --log-level INFO --host-port 0.0.0.0:8080 \
       sync --transform --dst-data-type DATA_TYPE_JSON_ID --skip-initial-sync \
       --namespace "CustomerOrders.customers" \
       --namespace "CustomerOrders.orders" \
       --namespace "ProductReviews.products" \
       --namespace "ProductReviews.reviews" \
       --namespace "ShoppingCarts" \
       --namespace-mapping "CustomerOrders.customers:CustomerOrders,CustomerOrders.orders:CustomerOrders,ProductReviews.products:ProductReviews,ProductReviews.reviews:ProductReviews,ShoppingCarts:ShoppingCarts" \
       sqlbatch --config=cfg.yml /dev/null --log-json dsync-transform://transform.yml
```

Cosmos connector command:
```
docker network create mynet

export URL="https://SOMETHING.documents.azure.com:443/"
export KEY="YOUR_PRIMARY_KEY"
docker run \
--network mynet --name cosmosnosqlconnector \
-e OTEL_SDK_DISABLED=true \
markadiom/cosmosnosqlconnector 8089 $URL $KEY 2>&1 > /tmp/java.log &
```

Dsync command to Cosmos:
```
docker run --rm --network mynet --entrypoint /simple -p 8080:8080 \
       -v ./dsync-transform.yml:/transform.yml \
       -v ./dsync_nosql_adventureworks.yaml:/cfg.yml \
       markadiom/dsynct-alx --log-level INFO --host-port 0.0.0.0:8080 \
       sync --transform --dst-data-type DATA_TYPE_JSON_ID \
       --namespace "CustomerOrders.customers" \
       --namespace "CustomerOrders.orders" \
       --namespace "ProductReviews.products" \
       --namespace "ProductReviews.reviews" \
       --namespace "ShoppingCarts" \
       --namespace-mapping "CustomerOrders.customers:AdventureWorks.CustomerOrders,CustomerOrders.orders:AdventureWorks.CustomerOrders,ProductReviews.products:AdventureWorks.ProductReviews,ProductReviews.reviews:AdventureWorks.ProductReviews,ShoppingCarts:AdventureWorks.ShoppingCarts" \
       sqlbatch --config=cfg.yml grpc://cosmosnosqlconnector:8089 --insecure dsync-transform://transform.yml
```
