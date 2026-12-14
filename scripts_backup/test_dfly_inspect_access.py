import contextlib
import io
import json
import runpy
import subprocess
import sys
import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch


class AccessChecksTest(unittest.TestCase):
    def setUp(self) -> None:
        module = runpy.run_path(str(Path(__file__).with_name("dfly-inspect")))
        self.run_inspect = module["run_command"]
        namespace = self.run_inspect.__globals__
        self.temp_dir = Path(self.enterContext(tempfile.TemporaryDirectory()))
        self.credentials = self.temp_dir / "credentials"
        self.history_dir = self.temp_dir / "history"
        self.enterContext(
            patch.dict(
                namespace,
                {
                    "DFADMIN_CREDENTIALS_PATH": self.credentials,
                    "HISTORY_DIR": self.history_dir,
                },
            )
        )
        self.enterContext(patch.object(namespace["shutil"], "which", side_effect=lambda name: name))
        self.subprocess_run = self.enterContext(patch.object(subprocess, "run"))
        self.save_login("prod")

    def save_login(self, environment: str) -> None:
        host = (
            "account.dragonflydb.cloud"
            if environment == "prod"
            else "account.dev.dragonflydb.cloud"
        )
        self.credentials.write_text(
            json.dumps(
                {
                    "access_endpoints": {"kinde_token_url": f"https://{host}/oauth2/token"},
                    "token": {"access_token": "must-not-appear-in-output"},
                }
            )
        )

    def run_command(self, *arguments: str) -> tuple[int, str]:
        output = io.StringIO()
        errors = io.StringIO()
        with (
            patch.object(sys, "argv", ["dfly-inspect", *arguments]),
            contextlib.redirect_stdout(output),
            contextlib.redirect_stderr(errors),
        ):
            result = self.run_inspect()
        self.stdout, self.stderr = output.getvalue(), errors.getvalue()
        return result, self.stdout + self.stderr

    def test_staging_login_for_prod_fails_before_backend_calls(self) -> None:
        self.save_login("staging")
        status, output = self.run_command("ad", "node_fixture")
        self.assertEqual(status, 1)
        self.assertIn("Required access checks failed:", output)
        self.assertIn("1. dfadmin control-plane access (--env prod)", output)
        self.assertIn("logged in to dfadmin for staging", output)
        self.assertIn("requires production", output)
        self.assertIn("dfadmin auth login --env prod", output)
        self.assertNotIn("must-not-appear-in-output", output)
        self.subprocess_run.assert_not_called()

    def test_matching_staging_login_and_empty_list_allow_node_lookup(self) -> None:
        self.save_login("staging")
        self.subprocess_run.side_effect = [
            subprocess.CompletedProcess([], 0, '{"datastores":null}', ""),
            subprocess.CompletedProcess([], 0, "private_ip: 192.0.2.1\n", ""),
        ]
        status, output = self.run_command("ad", "node_fixture", "--env", "staging")
        self.assertEqual(status, 0)
        self.assertIn("Private IP: 192.0.2.1", output)
        commands = [call.args[0] for call in self.subprocess_run.call_args_list]
        self.assertEqual(
            commands,
            [
                ["dfadmin-wrapper", "--env", "staging", "datastore", "list", "--output", "json"],
                ["dfadmin-wrapper", "--env", "staging", "node", "show", "node_fixture"],
            ],
        )

    def test_authentication_error_with_success_exit_fails_preflight(self) -> None:
        self.subprocess_run.return_value = subprocess.CompletedProcess(
            [],
            0,
            "failed to get datastores: Failed to verify JWT: key ID was not found in the JWKS. (unauthorized)",
            "",
        )
        status, output = self.run_command("ad", "node_fixture")
        self.assertEqual(status, 1)
        self.assertIn("Required access checks failed:", output)
        self.assertIn("dfadmin auth login --env prod", output)
        self.assertIn("JWKS", output)
        self.assertNotIn("does not exist", output)
        self.subprocess_run.assert_called_once()

    def test_preflight_rejects_success_exit_without_a_datastore_list(self) -> None:
        self.subprocess_run.return_value = subprocess.CompletedProcess([], 0, "{}", "")
        status, output = self.run_command("ad", "node_fixture")
        self.assertEqual(status, 1)
        self.assertIn("1. dfadmin control-plane access (--env prod)", output)
        self.assertIn("unexpected response", output)
        self.subprocess_run.assert_called_once()

    def test_node_lookup_distinguishes_authentication_from_missing_resource(self) -> None:
        for reply, expected in (
            (
                subprocess.CompletedProcess(
                    [],
                    1,
                    "",
                    "get node warnings: Failed to verify JWT: key ID was not found in the JWKS. (unauthorized)",
                ),
                "dfadmin auth login --env prod",
            ),
            (
                subprocess.CompletedProcess([], 0, "failed to get node: not found", ""),
                "node node_fixture does not exist in --env prod",
            ),
            (
                subprocess.CompletedProcess([], 1, "", "get node warnings: route not found"),
                "get node warnings: route not found",
            ),
            (
                subprocess.CompletedProcess(
                    [], 1, "", "get node warnings: permission denied (forbidden)"
                ),
                "dfadmin permission denied for --env prod",
            ),
        ):
            with self.subTest(reply=reply):
                self.subprocess_run.side_effect = [
                    subprocess.CompletedProcess([], 0, '{"datastores":[]}', ""),
                    reply,
                ]
                status, output = self.run_command("ad", "node_fixture")
                self.assertEqual(status, 1)
                self.assertIn(expected, output)
                self.assertEqual("does not exist" in output, "does not exist" in expected)
                self.assertEqual("dfadmin auth login" in output, "dfadmin auth login" in expected)

    def test_doctor_aggregates_failures_and_preserves_ssh_cause(self) -> None:
        self.save_login("staging")
        self.subprocess_run.side_effect = [
            subprocess.CompletedProcess([], 1, "", "Grafana rejected the request"),
            subprocess.CompletedProcess([], 0, "test-gcloud-access-token", ""),
            subprocess.CompletedProcess([], 1, "", "Permission denied (publickey)."),
            subprocess.CompletedProcess([], 1, "", "No GitHub CLI login"),
        ]
        status, output = self.run_command(
            "doctor", "--ssh", 'gcloud compute ssh --zone "test-zone" "bastion"'
        )
        self.assertEqual(status, 1)
        self.assertIn("1. dfadmin control-plane access", output)
        self.assertIn("2. Grafana dashboard access", output)
        self.assertIn("3. SSH access through the production proxy server", output)
        self.assertIn("Permission denied (publickey).", output)
        self.assertIn("4. GitHub CLI authentication", output)
        self.assertNotIn("test-gcloud-access-token", output)
        ssh_command = self.subprocess_run.call_args_list[2].args[0]
        self.assertEqual(
            ssh_command[:6], ["gcloud", "compute", "ssh", "--zone", "test-zone", "bastion"]
        )

    def test_prod_collect_uses_default_bastion_without_an_override(self) -> None:
        self.subprocess_run.side_effect = [
            subprocess.CompletedProcess([], 0, '{"datastores":[]}', ""),
            subprocess.CompletedProcess([], 0, "test-gcloud-access-token", ""),
            subprocess.CompletedProcess([], 0, "", ""),
        ]
        namespace = self.run_inspect.__globals__

        def fake_collect(*_args: object) -> int:
            node_command = namespace["remote_ssh_command"]("", "192.0.2.1")
            self.assertEqual(node_command[:8], self.subprocess_run.call_args_list[2].args[0][:8])
            print('{"mock_collection": true}')
            return 0

        with patch.dict(namespace, {"collect_evidence": fake_collect}):
            status, output = self.run_command(
                "--no-record",
                "collect",
                "node_fixture",
                "--output-dir",
                str(self.temp_dir / "collect"),
                "--include-only",
                "info-logs,journal",
                "--since",
                "2026-12-14 04:05:00 UTC",
                "--until",
                "2026-12-14 04:15:00 UTC",
                "--extract",
            )
        self.assertEqual(status, 0)
        self.assertEqual(json.loads(self.stdout), {"mock_collection": True})
        self.assertIn("Using the default production bastion: bastion-vm", self.stderr)
        self.assertIn("pass --ssh=", self.stderr)
        self.assertNotIn("test-gcloud-access-token", output)
        self.assertEqual(self.subprocess_run.call_count, 3)
        self.subprocess_run.assert_called_with(
            [
                "gcloud",
                "compute",
                "ssh",
                "--zone",
                "us-central1-b",
                "bastion-vm",
                "--project",
                "dragonflydb",
                "--quiet",
                "--command=true",
                "--ssh-flag=-oBatchMode=yes",
                "--ssh-flag=-oNumberOfPasswordPrompts=0",
                "--ssh-flag=-oKbdInteractiveAuthentication=no",
            ],
            stdin=subprocess.DEVNULL,
            text=True,
            capture_output=True,
            check=False,
            timeout=20,
        )

    def test_staging_never_uses_production_or_unscoped_bastion(self) -> None:
        self.save_login("staging")
        self.history_dir.mkdir()
        saved = json.dumps({"command": "gcloud compute ssh prod-only"})
        (self.history_dir / "deployment-ssh-connection-prod.json").write_text(saved)
        (self.history_dir / "deployment-ssh-connection.json").write_text(saved)
        self.subprocess_run.side_effect = [
            subprocess.CompletedProcess([], 0, '{"datastores":[]}', ""),
            subprocess.CompletedProcess([], 0, "[]", ""),
            subprocess.CompletedProcess([], 0, "", ""),
        ]
        status, output = self.run_command("doctor", "--env", "staging")
        self.assertEqual(status, 1)
        self.assertIn("No bastion SSH command is configured for this environment", output)
        self.assertIn("--ssh=", output)
        self.assertEqual(
            [call.args[0][0] for call in self.subprocess_run.call_args_list],
            ["dfadmin-wrapper", "gcx", "gh"],
        )

    def test_failed_probe_keeps_verified_override_and_does_not_try_default(self) -> None:
        command = "gcloud compute ssh custom-bastion"
        self.subprocess_run.side_effect = [
            subprocess.CompletedProcess([], 0, '{"datastores":[]}', ""),
            subprocess.CompletedProcess([], 0, "[]", ""),
            subprocess.CompletedProcess([], 0, "test-gcloud-access-token", ""),
            subprocess.CompletedProcess([], 0, "", ""),
            subprocess.CompletedProcess([], 0, "", ""),
        ]
        status, _ = self.run_command("doctor", "--ssh", command)
        self.assertEqual(status, 0)
        saved_path = self.history_dir / "deployment-ssh-connection-prod.json"
        self.assertEqual(json.loads(saved_path.read_text()), {"command": command})

        self.subprocess_run.reset_mock()
        self.subprocess_run.side_effect = [
            subprocess.CompletedProcess([], 0, '{"datastores":[]}', ""),
            subprocess.CompletedProcess([], 0, "[]", ""),
            subprocess.CompletedProcess([], 0, "test-gcloud-access-token", ""),
            subprocess.TimeoutExpired(command, 20),
            subprocess.CompletedProcess([], 0, "", ""),
        ]
        status, output = self.run_command("doctor")
        self.assertEqual(status, 1)
        self.assertIn("timed out", output)
        self.assertNotIn("Using the default production bastion", output)
        self.assertEqual(json.loads(saved_path.read_text()), {"command": command})
        ssh_calls = [
            call.args[0][:4]
            for call in self.subprocess_run.call_args_list
            if call.args[0][:3] == ["gcloud", "compute", "ssh"]
        ]
        self.assertEqual(ssh_calls, [["gcloud", "compute", "ssh", "custom-bastion"]])

    def test_single_dash_ssh_does_not_conflict_with_since(self) -> None:
        command = "gcloud compute ssh bastion"
        with patch.object(
            sys, "argv", ["dfly-inspect", "audit", "node_fixture", "-s", "now", "-ssh", command]
        ):
            arguments = self.run_inspect.__globals__["parse_arguments"]()
        self.assertEqual(arguments.since, "now")
        self.assertEqual(arguments.deployment_ssh_conn_command, command)

    def test_doctor_distinguishes_gcloud_login_from_bastion_ssh(self) -> None:
        self.subprocess_run.side_effect = [
            subprocess.CompletedProcess([], 0, '{"datastores":[]}', ""),
            subprocess.CompletedProcess([], 0, "[]", ""),
            subprocess.CompletedProcess([], 1, "", "No active Google Cloud account"),
            subprocess.CompletedProcess([], 0, "", ""),
        ]
        status, output = self.run_command(
            "doctor", "--deployment-ssh-conn-command", "gcloud compute ssh bastion"
        )
        self.assertEqual(status, 1)
        self.assertIn("1. Google Cloud authentication for bastion SSH", output)
        self.assertIn("No active Google Cloud account", output)
        self.assertNotIn("SSH access through the production proxy server", output)
        commands = [call.args[0] for call in self.subprocess_run.call_args_list]
        self.assertFalse(any(command[:3] == ["gcloud", "compute", "ssh"] for command in commands))


if __name__ == "__main__":
    unittest.main()
