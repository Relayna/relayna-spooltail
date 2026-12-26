# /// script
# requires-python = ">=3.11"
# dependencies = ["pyyaml==6.0.3"]
# ///
"""Test the rendered Helm deployment without cluster credentials."""

import json
import subprocess
import unittest
from pathlib import Path

import yaml

ROOT = Path(__file__).resolve().parents[1]
CHART = ROOT / "deploy/helm/spooltail"
AKS = ROOT / "deploy/aks"
PROFILE = ("-f", AKS / "values-aks-zrs.yaml")


def template(*args):
    return subprocess.run(
        ["helm", "template", "broker", CHART, "--namespace", "tasks", *args],
        check=False,
        capture_output=True,
        text=True,
    )


class HelmDeployment(unittest.TestCase):
    def render(self, *args, claim="broker-data", external=False):
        result = template(*args)
        self.assertEqual(result.returncode, 0, result.stderr)
        objects = list(yaml.safe_load_all(result.stdout))
        kinds = ["Deployment", "Service"]
        if not external:
            kinds.append("PersistentVolumeClaim")
        self.assertCountEqual([obj["kind"] for obj in objects], kinds)
        manifests = {obj["kind"]: obj for obj in objects}

        deployment = manifests["Deployment"]["spec"]
        self.assertEqual(deployment["replicas"], 1)
        self.assertEqual(deployment["strategy"], {"type": "Recreate"})
        pod = deployment["template"]["spec"]
        self.assertFalse(pod["automountServiceAccountToken"])
        self.assertTrue(pod["securityContext"]["runAsNonRoot"])
        self.assertEqual(pod["securityContext"]["fsGroup"], 10001)
        self.assertEqual(
            pod["securityContext"]["seccompProfile"]["type"], "RuntimeDefault"
        )
        self.assertEqual(
            pod["volumes"],
            [{"name": "data", "persistentVolumeClaim": {"claimName": claim}}],
        )
        [broker] = pod["containers"]
        self.assertEqual(broker["securityContext"]["capabilities"]["drop"], ["ALL"])
        self.assertFalse(broker["securityContext"]["allowPrivilegeEscalation"])
        self.assertEqual(
            broker["volumeMounts"], [{"name": "data", "mountPath": "/data"}]
        )
        env = {item["name"]: item["value"] for item in broker["env"]}
        self.assertEqual(env["SPOOLTAIL_DATA"], "/data")

        service = manifests["Service"]["spec"]
        self.assertEqual(service["type"], "ClusterIP")
        self.assertEqual(
            service["selector"], deployment["template"]["metadata"]["labels"]
        )
        ports = {"http": 7474, "grpc": 7443}
        self.assertEqual({p["targetPort"]: p["port"] for p in service["ports"]}, ports)
        self.assertEqual(
            {p["name"]: p["containerPort"] for p in broker["ports"]}, ports
        )
        self.assertEqual(
            broker["readinessProbe"]["httpGet"], {"path": "/readyz", "port": "http"}
        )
        self.assertEqual(broker["startupProbe"]["tcpSocket"]["port"], "grpc")
        self.assertEqual(broker["livenessProbe"]["httpGet"], {"path": "/livez", "port": "http"})
        self.assertEqual(pod["terminationGracePeriodSeconds"], int(env["SPOOLTAIL_DRAIN_SECS"]) + 10)
        startup = broker["startupProbe"]
        self.assertGreater(
            deployment["progressDeadlineSeconds"],
            startup["periodSeconds"] * startup["failureThreshold"],
        )
        return manifests.get("PersistentVolumeClaim"), pod, env

    def test_defaults_and_retention_upgrade(self):
        pvc, pod, env = self.render()
        self.assertNotIn("SPOOLTAIL_DASHBOARD", env)
        self.assertEqual(env["SPOOLTAIL_GRPC_TLS"], "off")
        self.assertNotIn("SPOOLTAIL_GRPC_CHECKPOINT_KEYS_FILE", env)
        self.assertNotIn("nodeSelector", pod)
        self.assertEqual(pvc["metadata"], {"name": "broker-data"})
        self.assertEqual(
            pvc["spec"],
            {
                "accessModes": ["ReadWriteOnce"],
                "resources": {"requests": {"storage": "1Gi"}},
            },
        )
        retained, _, _ = self.render("--is-upgrade", "--set", "persistence.keep=true")
        self.assertEqual(retained["spec"], pvc["spec"])
        self.assertEqual(retained["metadata"]["name"], pvc["metadata"]["name"])
        self.assertEqual(
            retained["metadata"]["annotations"]["helm.sh/resource-policy"], "keep"
        )

    def test_aks_profile_and_class(self):
        storage = yaml.safe_load((AKS / "premium-zrs.yaml").read_text())
        self.assertEqual(storage["kind"], "StorageClass")
        self.assertEqual(storage["provisioner"], "disk.csi.azure.com")
        self.assertEqual(storage["parameters"]["skuName"], "Premium_ZRS")
        self.assertEqual(storage["parameters"]["fsType"], "ext4")
        self.assertEqual(storage["reclaimPolicy"], "Retain")
        self.assertEqual(storage["volumeBindingMode"], "WaitForFirstConsumer")
        pvc, pod, env = self.render(*PROFILE)
        self.assertEqual(pvc["spec"]["storageClassName"], storage["metadata"]["name"])
        self.assertEqual(pvc["spec"]["accessModes"], ["ReadWriteOnce"])
        self.assertEqual(pvc["spec"]["resources"]["requests"]["storage"], "32Gi")
        self.assertEqual(
            pvc["metadata"]["annotations"]["helm.sh/resource-policy"], "keep"
        )
        self.assertEqual(pod["nodeSelector"]["kubernetes.io/arch"], "amd64")
        self.assertIn("requests", pod["containers"][0]["resources"])
        self.assertNotIn("SPOOLTAIL_DASHBOARD", env)

    def test_existing_claim_and_opt_in(self):
        self.render(
            "--is-upgrade",
            "--set-string",
            "persistence.existingClaim=broker-data",
            external=True,
        )
        _, pod, env = self.render(
            *PROFILE,
            "--set-string",
            "persistence.existingClaim=restored",
            "--set",
            "dashboard.enabled=true,startupFailureThreshold=400",
            external=True,
            claim="restored",
        )
        self.assertEqual(env["SPOOLTAIL_DASHBOARD"], "1")
        self.assertEqual(pod["containers"][0]["startupProbe"]["failureThreshold"], 400)

    def test_storage_policy_on_existing_volume(self):
        _, _, defaults = self.render()
        self.assertNotIn("SPOOLTAIL_RETENTION", defaults)
        self.assertNotIn("SPOOLTAIL_PACK_SEALED", defaults)
        self.assertEqual(defaults["SPOOLTAIL_DISK_LIMIT_BYTES"], "0")
        retention = {
            "jobs": {"hot_for": "1h", "retain_for": "2d", "work_groups": ["a", "b"],
                     "dedup_for": "3d", "checkpoint_for": "1d"},
            "status": {"hot_for": "1d", "retain_for": "30d"},
        }
        _, _, env = self.render(
            "--set-string", "persistence.existingClaim=restored,diskLimitBytes=8589934592",
            "--set", "packSealed=true,packMinAgeSeconds=0,retireAuditTopics[0]=status",
            "--set-json", "retention=" + json.dumps(retention),
            external=True, claim="restored",
        )
        self.assertEqual(env["SPOOLTAIL_DISK_LIMIT_BYTES"], "8589934592")
        self.assertEqual(env["SPOOLTAIL_PACK_SEALED"], "1")
        self.assertEqual(env["SPOOLTAIL_PACK_MIN_AGE_SECS"], "0")
        self.assertEqual(json.loads(env["SPOOLTAIL_RETENTION"]), retention)
        self.assertEqual(json.loads(env["SPOOLTAIL_RETIRE_AUDIT_TOPICS"]), ["status"])

    def test_bridge_secret_enables_tls_and_mounts_only_required_files(self):
        result = template("--set-string", "bridgeSecretName=bridge-credentials")
        self.assertEqual(result.returncode, 0, result.stderr)
        deployment = next(obj for obj in yaml.safe_load_all(result.stdout) if obj["kind"] == "Deployment")
        pod = deployment["spec"]["template"]["spec"]
        [broker] = pod["containers"]
        env = {item["name"]: item["value"] for item in broker["env"]}
        self.assertEqual(env["SPOOLTAIL_GRPC_TLS"], "on")
        mount = next(v for v in broker["volumeMounts"] if v["name"] == "bridge")
        self.assertTrue(mount["readOnly"])
        secret = next(v["secret"] for v in pod["volumes"] if v["name"] == "bridge")
        self.assertEqual(secret["secretName"], "bridge-credentials")
        self.assertEqual(secret["defaultMode"], 0o440)
        files = {"TLS_CERT": "tls.crt", "TLS_KEY": "tls.key", "CHECKPOINT_KEYS_FILE": "checkpoints.json"}
        self.assertEqual({item["key"]: item["path"] for item in secret["items"]},
                         {name: name for name in files.values()})
        for variable, name in files.items():
            self.assertEqual(env["SPOOLTAIL_GRPC_" + variable], mount["mountPath"] + "/" + name)

    def test_profiles_use_only_the_existing_bridge_secret(self):
        result = template("--set-string", "bridgeSecretName=bridge", "--set", "bridgeProfiles=true")
        self.assertEqual(result.returncode, 0, result.stderr)
        deployment = next(obj for obj in yaml.safe_load_all(result.stdout) if obj["kind"] == "Deployment")
        pod = deployment["spec"]["template"]["spec"]
        env = {item["name"]: item["value"] for item in pod["containers"][0]["env"]}
        self.assertEqual(env["SPOOLTAIL_BRIDGE_PROFILES_FILE"], "/etc/spooltail/bridge/profiles.json")
        secret = next(v["secret"] for v in pod["volumes"] if v["name"] == "bridge")
        self.assertIn({"key": "profiles.json", "path": "profiles.json"}, secret["items"])

    def test_authenticated_operator_and_distinct_replica_storage(self):
        args = ("--set-string", "bridgeSecretName=keys", "--set", "brokerAccess=true")
        result = template(*args, "--set-string", "replicaClaim=snapshots")
        self.assertEqual(result.returncode, 0, result.stderr)
        deployment = next(obj for obj in yaml.safe_load_all(result.stdout) if obj["kind"] == "Deployment")
        pod = deployment["spec"]["template"]["spec"]
        [broker] = pod["containers"]
        env = {item["name"]: item["value"] for item in broker["env"]}
        self.assertEqual(env["SPOOLTAIL_ACCESS_FILE"], "/etc/spooltail/bridge/access.json")
        self.assertEqual(env["SPOOLTAIL_REPLICA_DIR"], "/replicas")
        self.assertEqual(env["SPOOLTAIL_GRPC_TLS"], "on")
        self.assertEqual(broker["readinessProbe"]["httpGet"], {"path": "/readyz", "port": "http"})
        self.assertIn({"name": "replicas", "mountPath": "/replicas"}, broker["volumeMounts"])
        volumes = {v["name"]: v for v in pod["volumes"]}
        self.assertEqual(volumes["replicas"]["persistentVolumeClaim"]["claimName"], "snapshots")
        self.assertIn({"key": "access.json", "path": "access.json"}, volumes["bridge"]["secret"]["items"])
        result = template(*args, "--set-string", "replicaClaim=broker-data")
        self.assertNotEqual(result.returncode, 0)
        self.assertIn("separate", result.stderr)

    def test_feedback_wakes_are_opt_in(self):
        for flags in [(), ("--set", "wakeDeferred=true")]:
            result = template(*flags)
            self.assertEqual(result.returncode, 0, result.stderr)
            docs = {obj["kind"]: obj for obj in yaml.safe_load_all(result.stdout)}
            [broker] = docs["Deployment"]["spec"]["template"]["spec"]["containers"]
            env = {item["name"]: item["value"] for item in broker["env"]}
            self.assertEqual(env.get("SPOOLTAIL_WAKE_DEFERRED"), "1" if flags else None)

    def test_production_profile_requires_credentials_and_preserves_data(self):
        profile = ("-f", CHART / "values-production.yaml")
        self.assertNotEqual(template(*profile).returncode, 0)
        endpoint = "http://localhost:4318/v1/traces"
        result = template(*profile, "--set", "bridgeSecretName=keys,tracesEndpoint=" + endpoint)
        self.assertEqual(result.returncode, 0, result.stderr)
        docs = {obj["kind"]: obj for obj in yaml.safe_load_all(result.stdout)}
        pod = docs["Deployment"]["spec"]["template"]["spec"]
        [broker] = pod["containers"]
        env = {item["name"]: item["value"] for item in broker["env"]}
        self.assertEqual(env["SPOOLTAIL_GRPC_TLS"], "on")
        self.assertIn("SPOOLTAIL_ACCESS_FILE", env)
        self.assertEqual(env["SPOOLTAIL_DISK_RESERVE_BYTES"], "1073741824")
        self.assertEqual(env["SPOOLTAIL_REQUEST_LOG"], "1")
        self.assertEqual(env["OTEL_EXPORTER_OTLP_TRACES_ENDPOINT"], endpoint)
        self.assertEqual(pod["terminationGracePeriodSeconds"], 55)
        self.assertEqual(env["SPOOLTAIL_DRAIN_SECS"], "45")
        self.assertIn("requests", broker["resources"])
        annotations = docs["PersistentVolumeClaim"]["metadata"]["annotations"]
        self.assertEqual(annotations["helm.sh/resource-policy"], "keep")

    def ha(self, *args):
        return template(
            "-f", CHART / "values-production.yaml", "-f", CHART / "values-ha.yaml",
            "--set", "bridgeSecretName=broker-keys,replicaClaim=copies,ha.cluster=jobs",
            "--set", "persistence.storageClassName=replicated",
            *args,
        )

    def test_ha_startup_uses_only_the_enrolled_volume(self):
        result = self.ha("--set", "ha.replicaIntervalSeconds=35,ha.replicaKeep=5")
        self.assertEqual(result.returncode, 0, result.stderr)
        docs = {obj["kind"]: obj for obj in yaml.safe_load_all(result.stdout)}
        self.assertCountEqual(docs, ["Deployment", "Service", "PersistentVolumeClaim"])
        deployment = docs["Deployment"]["spec"]
        self.assertEqual(deployment["replicas"], 1)
        self.assertEqual(deployment["strategy"]["type"], "Recreate")
        pod = deployment["template"]["spec"]
        self.assertNotIn("initContainers", pod)
        [broker] = pod["containers"]
        self.assertEqual(broker["args"], ["ha", "jobs"])
        env = {item["name"]: item["value"] for item in broker["env"]}
        self.assertEqual(env["SPOOLTAIL_DATA"], "/data/broker")
        self.assertEqual(env["SPOOLTAIL_REPLICA_DIR"], "/replicas")
        self.assertEqual(env["SPOOLTAIL_REPLICA_INTERVAL_SECS"], "35")
        self.assertEqual(env["SPOOLTAIL_REPLICA_KEEP"], "5")
        self.assertEqual(broker["readinessProbe"]["httpGet"]["path"], "/readyz")
        pvc = docs["PersistentVolumeClaim"]
        self.assertEqual(pvc["spec"]["accessModes"], ["ReadWriteOncePod"])
        self.assertEqual(pvc["spec"]["storageClassName"], "replicated")
        self.assertEqual(pvc["metadata"]["annotations"]["helm.sh/resource-policy"], "keep")

    def test_ha_jobs_are_offline_and_restore_mounts_copies_read_only(self):
        for op in ["initialize", "restore"]:
            args = ["--set", "ha.operation=" + op, "--set", "persistence.existingClaim=target"]
            if op == "restore":
                args += ["--set", "ha.restore.sourceFenced=true,ha.restore.snapshot=snapshot-123",
                         "--set-string", "ha.restore.sha256=" + "a" * 64]
            result = self.ha(*args)
            self.assertEqual(result.returncode, 0, result.stderr)
            docs = {obj["kind"]: obj for obj in yaml.safe_load_all(result.stdout)}
            self.assertCountEqual(docs, ["Service", "Job"])
            spec = docs["Job"]["spec"]
            self.assertEqual(spec["backoffLimit"], 0)
            pod = spec["template"]["spec"]
            self.assertEqual(pod["restartPolicy"], "Never")
            self.assertFalse(pod["automountServiceAccountToken"])
            [job] = pod["containers"]
            volumes = {v["name"]: v for v in pod["volumes"]}
            self.assertEqual(volumes["data"]["persistentVolumeClaim"]["claimName"], "target")
            self.assertEqual([s["key"] for s in volumes["bridge"]["secret"]["items"]], ["access.json"])
            self.assertNotIn("ports", job)
            if op == "initialize":
                self.assertEqual(job["args"], ["ha-init", "jobs"])
                self.assertNotIn("replicas", volumes)
            else:
                self.assertEqual(job["args"], ["restore-ha", "jobs", "/replicas/snapshot-123",
                                               "a" * 64, "3600", "--source-fenced"])
                self.assertTrue(volumes["replicas"]["persistentVolumeClaim"]["readOnly"])

    def test_ha_rejects_unprotected_or_ambiguous_storage(self):
        for value in ["ha.cluster=", "brokerAccess=false", "replicaClaim=",
                      "persistence.storageClassName=", "persistence.keep=false",
                      "ha.operation=restore", "ha.replicaKeep=0", "ha.replicaIntervalSeconds=0",
                      "ha.operation=restore,ha.restore.snapshot=../snapshot-123",
                      "ha.operation=restore,ha.restore.snapshot=snapshot-123,ha.restore.sha256=" + "a"*64]:
            with self.subTest(value=value):
                self.assertNotEqual(self.ha("--set", value).returncode, 0)
        self.assertNotEqual(template("--set", "ha.operation=initialize").returncode, 0)

    def test_invalid_values_fail_closed(self):
        for flag, value in [
            ("--set-string", "bridgeSecretName=wrong/name"),
            ("--set", "bridgeProfiles=true"),
            ("--set", "brokerAccess=true"),
            ("--set", "drainSeconds=0"),
            ("--set", "drainSeconds=3601"),
            ("--set-string", "diskLimitBytes=-1"),
            ("--set", "packMinAgeSeconds=-1"),
            ("--set", "retention.jobs.dedup_for=2d,retention.jobs.hot_for=1d,retention.jobs.retain_for=2d"),
            ("--set-string", "diskReserveBytes=-1"),
            ("--set-string", "tracesEndpoint=invalid"),
            ("--set-string", "replicaClaim=snapshots"),
            ("--set-string", "dashboard.enabled=false"),
            ("--set-string", "wakeDeferred=false"),
            ("--set-string", "persistence.keep=false"),
            ("--set-string", "persistence.existingClaim=wrong/name"),
            ("--set", "startupFailureThreshold=0"),
        ]:
            with self.subTest(value=value):
                result = template(flag, value)
                self.assertNotEqual(result.returncode, 0)
                self.assertIn(value.split("=")[0].split(".")[-1], result.stderr)


if __name__ == "__main__":
    unittest.main()
