import csv,sys
docs=[]
for r in csv.DictReader(open(sys.argv[1])):
    g=int(r["gpu"])
    cap=f"""    alibabacloud.com/gpu-count: '{g}'
    alibabacloud.com/gpu-milli: '{g*1000}'
    cpu: {r['cpu_milli']}m
    memory: {r['memory_mib']}Mi
    pods: '1001'"""
    docs.append(f"""apiVersion: v1
kind: Node
metadata:
  labels:
    alibabacloud.com/gpu-card-model: {r['model']}
    beta.kubernetes.io/os: linux
    kubernetes.io/hostname: {r['sn']}
    kubernetes.io/os: linux
  name: {r['sn']}
status:
  allocatable:
{cap}
  capacity:
{cap}
""")
print("\n---\n\n".join(docs),end="")
