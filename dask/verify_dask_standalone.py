from dask.distributed import Client, Security
import dask.array as da
import sys
import dask_ml
import dask_bigquery

import numpy as np

print("imports processed")

master_hostname = "localhost"
if len(sys.argv) > 1:
  master_hostname = sys.argv[1]

print("Master node hostname: " + master_hostname)
print("Verifying plaintext TCP connection is rejected...")
try:
  Client(f"tcp://{master_hostname}:8786", timeout="5s")
  raise AssertionError("Unauthenticated plaintext TCP connection unexpectedly succeeded!")
except Exception as exc:
  if isinstance(exc, AssertionError):
    raise
  print(f"Plaintext TCP connection properly rejected: {exc}")

print("timeout here means scheduler service may not be running")
security = Security(
    tls_ca_file="/etc/dask/tls/ca.pem",
    tls_client_cert="/etc/dask/tls/client.pem",
    tls_client_key="/etc/dask/tls/client-key.pem",
    require_encryption=True,
)
client = Client(f"tls://{master_hostname}:8786", security=security)

print("Client instantiated")

x = da.sum(np.ones(5))

print("Simple dask array defined")
print("timeout here means worker service may not be running")
x.compute()

print("Simple dask array computed")

# https://examples.dask.org/array.html
x = da.random.random((10000, 10000), chunks=(1000, 1000))

print("Multi-dimension dask array defined")
x.compute()

print("Multi-dimension dask array computed")

y = x + x.T
z = y[::2, 5000:].mean(axis=1)

print("mean analysis defined")

z.compute()

print("mean analysis computed")
