#!/usr/bin/env python3
"""
Initialize Azure Cosmos DB NoSQL database and containers for AdventureWorks.

Creates:
- Database: AdventureWorks (10000 RU shared throughput)
- Container: CustomerOrders (partition key: /partitionKey)
- Container: ProductReviews (partition key: /partitionKey)
- Container: ShoppingCarts (partition key: /partitionKey, TTL: 86400s)

Usage:
    python init_cosmos.py [--drop]
"""

import argparse

from azure.cosmos import CosmosClient, PartitionKey
from azure.cosmos.exceptions import CosmosResourceExistsError, CosmosResourceNotFoundError

URL = "https://SOMETHING.documents.azure.com:443/"
KEY = "YOUR_PRIMARY_KEY"
DATABASE_NAME = "AdventureWorks"
SHARED_THROUGHPUT = 10000

CONTAINERS = [
    {"id": "CustomerOrders", "partition_key": "/partitionKey", "ttl": None},
    {"id": "ProductReviews", "partition_key": "/partitionKey", "ttl": None},
    {"id": "ShoppingCarts", "partition_key": "/partitionKey", "ttl": 86400},
]


def main():
    parser = argparse.ArgumentParser(description="Initialize Cosmos DB for AdventureWorks")
    parser.add_argument("--drop", action="store_true", help="Drop the database before creating")
    args = parser.parse_args()

    client = CosmosClient(URL, KEY)

    # Drop database if requested
    if args.drop:
        print(f"Dropping database '{DATABASE_NAME}'...")
        try:
            client.delete_database(DATABASE_NAME)
            print(f"  Database '{DATABASE_NAME}' dropped.")
        except CosmosResourceNotFoundError:
            print(f"  Database '{DATABASE_NAME}' does not exist.")

    # Create database with shared throughput
    print(f"Creating database '{DATABASE_NAME}' with {SHARED_THROUGHPUT} RU/s shared throughput...")
    try:
        database = client.create_database(DATABASE_NAME, offer_throughput=SHARED_THROUGHPUT)
        print(f"  Database '{DATABASE_NAME}' created.")
    except CosmosResourceExistsError:
        database = client.get_database_client(DATABASE_NAME)
        print(f"  Database '{DATABASE_NAME}' already exists.")

    # Create containers
    for container_config in CONTAINERS:
        container_id = container_config["id"]
        partition_key = PartitionKey(path=container_config["partition_key"])
        ttl = container_config["ttl"]

        print(f"Creating container '{container_id}'...")
        try:
            kwargs = {"id": container_id, "partition_key": partition_key}
            if ttl is not None:
                kwargs["default_ttl"] = ttl
            container = database.create_container(**kwargs)
            ttl_info = f" (TTL: {ttl}s)" if ttl else ""
            print(f"  Container '{container_id}' created{ttl_info}.")
        except CosmosResourceExistsError:
            print(f"  Container '{container_id}' already exists.")

    print("\nDone! Cosmos DB initialized successfully.")


if __name__ == "__main__":
    main()
