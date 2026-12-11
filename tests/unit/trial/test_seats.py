"""SeatsTrial end to end against a fake Compose runner and scripted agents.

Order comes from events, never from sleeps; only the agent-timeout and setup
timeout cases rely on time.
"""

import asyncio
import contextlib
import json
import shutil
import subprocess
from collections import defaultdict
from pathlib import Path
from typing import Any
from unittest.mock import AsyncMock, MagicMock
from uuid import uuid4

import pytest

from harbor.agents.base import BaseAgent
from harbor.agents.installed.base import (
    AgentAuthenticationError,
    BaseInstalledAgent,
    NonZeroAgentExitCodeError,
)
from harbor.agents.installed.codex import Codex
from harbor.environments.base import BaseEnvironment, ExecResult
from harbor.environments.capabilities import EnvironmentCapabilities
from harbor.environments.docker.docker import DockerEnvironment
from harbor.environments.factory import EnvironmentFactory
from harbor.environments.seat import SeatEnvironment
from harbor.models.agent.context import AgentContext
from harbor.models.environment_type import EnvironmentType
from harbor.models.job.result import JobStats
from harbor.models.trial.config import (
    AgentConfig,
    SourceTrialConfig,
    TaskConfig,
    TrialConfig,
    VerifierConfig,
)
from harbor.models.trial.result import TrialResult
from harbor.models.verifier.result import VerifierResult
from harbor.trial.seats import SeatsTrial
from harbor.trial.single_step import SingleStepTrial
from harbor.trial.trial import Trial

EVENTS: list[tuple[str, ...]] = []
WAITERS: dict[tuple[str, ...], asyncio.Event] = {}
RELEASE: defaultdict[str, asyncio.Event] = defaultdict(asyncio.Event)


def note(*event: str) -> None:
    EVENTS.append(event)
    if event in WAITERS:
        WAITERS[event].set()


async def seen(*event: str) -> None:
    if event not in EVENTS:
        await WAITERS.setdefault(event, asyncio.Event()).wait()


def index(*event: str) -> int:
    return EVENTS.index(event)


class ScriptedAgent(BaseAgent):
    """Ends at once, or when released if ``hold``, or as ``fail`` says."""

    def __init__(self, *args, hold: bool = False, fail: str = "", **kwargs):
        super().__init__(*args, **kwargs)
        self.hold = hold
        self.fail = fail

    @staticmethod
    def name() -> str:
        return "scripted"

    def version(self) -> str:
        return "1.0"

    async def setup(self, environment: BaseEnvironment) -> None:
        assert isinstance(environment, SeatEnvironment)
        note("setup", environment.service)
        if self.fail == "setup":
            await asyncio.Event().wait()

    async def run(
        self, instruction: str, environment: BaseEnvironment, context: AgentContext
    ) -> None:
        assert isinstance(environment, SeatEnvironment)
        seat = environment.service
        note("run", seat, instruction)
        self.logger.info("working")
        await environment.exec(f"echo {seat} is working")
        for key, value in self.extra_env.items():
            (self.logs_dir / "log.txt").write_text(f"{key}={value}\n")
        try:
            if self.fail == "exit":
                raise NonZeroAgentExitCodeError("exit 1")
            if self.fail == "auth":
                raise AgentAuthenticationError("401 invalid api key")
            if self.fail == "crash":
                raise RuntimeError(f"{seat} crashed")
            if self.hold:
                await RELEASE[seat].wait()
            context.cost_usd = 0.5
            note("ended", seat)
        except asyncio.CancelledError:
            note("stopped", seat)
            if self.fail == "crash-on-cancel":
                raise RuntimeError(f"{seat} crashed while stopping")
            raise


AGENT = f"{__name__}:ScriptedAgent"


def _task_dir(
    root: Path,
    timeout_sec: float = 30,
    extra: str = "",
    *,
    agents: dict[str, str] | None = None,
) -> Path:
    if agents is None:
        agents = {"maya": "", "raj": "", "lee": "under_test = false"}
    task_dir = root / "hello"
    (task_dir / "environment").mkdir(parents=True)
    (task_dir / "environment" / "docker-compose.yaml").write_text(
        "services:\n  main: {}\n" + "".join(f"  {seat}: {{}}\n" for seat in agents)
    )
    (task_dir / "instructions").mkdir()
    for seat in agents:
        (task_dir / "instructions" / f"{seat}.md").write_text(f"You are {seat}.")
    (task_dir / "tests").mkdir()
    (task_dir / "tests" / "test.sh").write_text("#!/bin/bash\n")
    (task_dir / "task.toml").write_text(
        f"[agent]\ntimeout_sec = {timeout_sec}\n{extra}\n"
        + "".join(f"[agents.{seat}]\n{fields}\n" for seat, fields in agents.items())
    )
    return task_dir


def _participant(seat: str, **kwargs: Any) -> dict[str, Any]:
    return {"seat": seat, "import_path": AGENT, "kwargs": kwargs}


def _config(task_dir: Path, *participants: dict[str, Any], **kwargs) -> TrialConfig:
    return TrialConfig(
        task=TaskConfig(path=task_dir),
        trials_dir=task_dir.parent / "trials",
        participants=list(participants),
        **kwargs,
    )


def _service_and_user(command: list[str]) -> tuple[str, str]:
    service = command[command.index("sh") - 1]
    user = command[command.index("-u") + 1] if "-u" in command else ""
    return service, user


async def compose(command: list[str], **_: Any) -> ExecResult:
    note("compose", *command)
    if command[0] != "exec" or "sh" not in command:
        return ExecResult(stdout="", return_code=0)
    if command[-1] == "exec bash -c 'id -u'":
        return ExecResult(stdout="1000\n", return_code=0)
    return ExecResult(stdout="", return_code=0)


async def _seats_trial(config: TrialConfig) -> SeatsTrial:
    EVENTS.clear()
    WAITERS.clear()
    RELEASE.clear()
    trial = await Trial.create(config)
    assert isinstance(trial, SeatsTrial)
    project = trial.agent_environment
    project._run_docker_compose_command = AsyncMock(side_effect=compose)
    project.start = AsyncMock()
    project.stop = AsyncMock(side_effect=lambda delete: note("stop"))
    trial._run_shared_verifier = AsyncMock(
        side_effect=lambda **_: note("verify") or VerifierResult(rewards={"maya": 1})
    )
    return trial


def _verified(trial: SeatsTrial) -> bool:
    return ("verify",) in EVENTS


def _seat_results(result) -> dict[str, Any]:
    return {seat.seat: seat for seat in result.seat_results or []}


async def test_trial_create_routes_seat_tasks(tmp_path: Path):
    trial = await _seats_trial(
        _config(
            _task_dir(tmp_path),
            _participant("maya"),
            _participant("raj"),
            _participant("lee"),
        )
    )

    assert [seat.name for seat in trial.seats] == ["maya", "raj", "lee"]
    assert trial.agent is trial.seats[0].agent
    assert trial.seats[2].under_test is False
    assert trial.seats[0].paths.agent_dir == trial.paths.trial_dir / "seats/maya/agent"
    assert trial.agent_environment.task_env_config is trial.task.config.environment
    assert "COMPOSE_PROFILES" not in trial.agent_environment.task_env_config.env


async def test_sail_applies_one_policy_during_all_seat_runs(tmp_path, monkeypatch):
    create = EnvironmentFactory.create_environment_from_config

    def create_fake_sail(*, config, **kwargs):
        assert config.type == EnvironmentType.SAIL
        return create(
            config=config.model_copy(update={"type": EnvironmentType.DOCKER}), **kwargs
        )

    monkeypatch.setattr(
        EnvironmentFactory,
        "create_environment_from_config",
        staticmethod(create_fake_sail),
    )
    monkeypatch.setattr(
        DockerEnvironment,
        "capabilities",
        property(
            lambda _: EnvironmentCapabilities(
                disable_internet=True,
                network_allowlist=True,
                network_allowlist_hostnames=True,
                dynamic_network_policy=True,
                docker_compose=True,
            )
        ),
    )
    trial = await _seats_trial(
        _config(
            _task_dir(
                tmp_path,
                extra='network_mode = "allowlist"\nallowed_hosts = ["inference.example"]',
            ),
            _participant("maya"),
            _participant("raj"),
            _participant("lee", hold=True),
            environment={"type": "sail"},
        )
    )
    trial.agent_environment.set_network_policy = AsyncMock(
        side_effect=lambda policy: note(
            "network", policy.network_mode.value, *policy.allowed_hosts
        )
    )
    for seat in trial.seats:
        seat.environment.kill_exec_processes = AsyncMock(
            side_effect=lambda seat=seat: note("kill", seat.name)
        )
        seat.agent.set_web_tools_disabled = AsyncMock()

    await trial.run()

    restricted = index("network", "allowlist", "inference.example")
    restored = index("network", "public")
    assert index("setup", "lee") < restricted
    assert restricted < index("run", "maya", "You are maya.")
    assert index("kill", "lee") < restored < index("verify")
    for seat in trial.seats:
        seat.agent.set_web_tools_disabled.assert_awaited_once_with(
            True, seat.environment
        )

    for seat in trial.seats:
        seat.agent = MagicMock(spec=BaseInstalledAgent)
        seat.agent.model_connection.inference_base_url = f"https://{seat.name}.test/api"
    assert trial._network_plan().agent_phase.allowed_hosts == [
        "inference.example",
        "maya.test",
        "raj.test",
        "lee.test",
    ]


@pytest.mark.parametrize(
    ("optional", "task_profiles", "profiles"),
    [
        ([], None, ""),
        (["opt2", "opt1"], None, "opt1,opt2"),
        (["opt2", "opt1"], "${EXTRA_PROFILES}", "metrics,opt2,opt1"),
        (["opt2"], "metrics", "metrics,opt2"),
    ],
)
async def test_only_filled_optional_seats_run(
    tmp_path: Path, monkeypatch, optional, task_profiles, profiles
):
    monkeypatch.setenv("EXTRA_PROFILES", " metrics, opt2 ,, metrics ")
    monkeypatch.setenv("COMPOSE_PROFILES", "*")
    task_env = {"OTHER": "value"}
    if task_profiles is not None:
        task_env["COMPOSE_PROFILES"] = task_profiles
    task = _task_dir(
        tmp_path,
        extra="[environment.env]\n"
        + "\n".join(f'{key} = "{value}"' for key, value in task_env.items()),
        agents={"maya": "", "opt1": "optional = true", "opt2": "optional = true"},
    )
    trial = await _seats_trial(
        _config(task, *(_participant(s) for s in [*optional, "maya"]))
    )
    expected = ["maya", *sorted(optional)]
    assert [s.name for s in trial.seats] == expected
    assert trial.task.config.environment.env == task_env
    project = trial.agent_environment
    assert isinstance(project, DockerEnvironment)
    assert project.task_env_config.env == {**task_env, "COMPOSE_PROFILES": profiles}
    assert project._compose_env_vars()["COMPOSE_PROFILES"] == profiles

    result = await trial.run()
    assert result.exception_info is None
    assert list(_seat_results(result)) == expected
    for event in ("setup", "run"):
        assert {e[1] for e in EVENTS if e[0] == event} == set(expected)
    assert {
        e[2]
        for e in EVENTS
        if e[:2] == ("compose", "cp") and e[2].endswith(":/logs/agent/.")
    } == {f"{s}:/logs/agent/." for s in expected}


@pytest.mark.parametrize("participants", [[], ["support"], ["unknown"]])
async def test_launch_requires_a_filled_seat_under_test(tmp_path: Path, participants):
    task = _task_dir(
        tmp_path,
        agents={
            "opt": "optional = true",
            "support": "optional = true\nunder_test = false",
        },
    )
    with pytest.raises(ValueError, match="at least one filled seat must be under_test"):
        await Trial.create(_config(task, *(_participant(s) for s in participants)))


async def test_optional_profiles_restored_on_environment_error(
    tmp_path: Path, monkeypatch
):
    trial = await _seats_trial(
        _config(
            _task_dir(tmp_path, agents={"opt": "optional = true"}), _participant("opt")
        )
    )
    original = trial.task.config.environment

    def fail_init(self):
        assert self.task.config.environment.env["COMPOSE_PROFILES"] == "opt"
        raise ValueError("invalid environment")

    monkeypatch.setattr(SingleStepTrial, "_init_agent_environment", fail_init)
    with pytest.raises(ValueError, match="invalid environment"):
        trial._init_agent_environment()
    assert trial.task.config.environment is original
    assert original.env == {}


@pytest.mark.parametrize("filled", [False, True])
async def test_compose_selects_only_filled_optional_services(
    tmp_path: Path, monkeypatch, filled
):
    if (
        not shutil.which("docker")
        or subprocess.run(
            ["docker", "compose", "version"], capture_output=True
        ).returncode
    ):
        pytest.skip("Docker Compose is not installed")
    monkeypatch.setenv("COMPOSE_PROFILES", "opt")
    task = _task_dir(tmp_path, agents={"maya": "", "opt": "optional = true"})
    compose_file = task / "environment" / "docker-compose.yaml"
    compose_file.write_text(
        "services:\n  main: {image: busybox}\n  maya: {image: busybox}\n"
        "  opt: {image: busybox, profiles: [opt]}\n"
    )
    seats = ["maya", "opt"] if filled else ["maya"]
    trial = await _seats_trial(_config(task, *(_participant(s) for s in seats)))
    project = trial.agent_environment
    assert isinstance(project, DockerEnvironment)
    services = subprocess.check_output(
        ["docker", "compose", "-f", str(compose_file), "config", "--services"],
        env=project._compose_env_vars(),
        text=True,
    )
    assert set(services.splitlines()) == {"main", *seats}


async def test_trial_create_keeps_ordinary_tasks_single_step(tmp_path: Path):
    task_dir = tmp_path / "plain"
    (task_dir / "environment").mkdir(parents=True)
    (task_dir / "environment" / "Dockerfile").write_text("FROM ubuntu\n")
    (task_dir / "instruction.md").write_text("Do it.")
    (task_dir / "task.toml").write_text("[agent]\ntimeout_sec = 5\n")
    (task_dir / "tests").mkdir()
    (task_dir / "tests" / "test.sh").write_text("#!/bin/bash\n")
    plain = TrialConfig(
        task=TaskConfig(path=task_dir), verifier=VerifierConfig(disable=True)
    )

    assert type(await Trial.create(plain)) is SingleStepTrial
    with pytest.raises(ValueError, match="takes agent, not participants"):
        await Trial.create(
            plain.model_copy(update={"participants": [_participant("maya")]})
        )


@pytest.mark.parametrize("ending", ["normal", "timeout", "cancel", "error"])
async def test_seat_trajectory_sync_wraps_play_and_finishes_before_collection(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, ending: str
):
    hold = ending in {"timeout", "cancel"}
    trial = await _seats_trial(
        _config(
            _task_dir(tmp_path, timeout_sec=0.2 if ending == "timeout" else 30),
            _participant("maya", hold=hold, fail="crash" if ending == "error" else ""),
            _participant("raj", hold=hold),
            _participant("lee", hold=True),
        )
    )
    active = set()
    by_environment = {seat.environment: seat for seat in trial.seats}

    @contextlib.asynccontextmanager
    async def sync(environment, agent, directory):
        seat = by_environment[environment]
        assert agent is seat.agent
        assert directory == seat.paths.agent_dir
        active.add(seat.name)
        note("sync-start", seat.name)
        try:
            yield
        finally:
            active.remove(seat.name)
            note("sync-stop", seat.name)

    monkeypatch.setattr("harbor.trial.seats.sync_trajectory", sync)
    original_run = ScriptedAgent.run

    async def run_agent(self, instruction, environment, context):
        assert environment.service in active
        await original_run(self, instruction, environment, context)

    monkeypatch.setattr(ScriptedAgent, "run", run_agent)
    run = asyncio.create_task(trial.run())
    if ending == "cancel":
        await seen("run", "maya", "You are maya.")
        await seen("run", "raj", "You are raj.")
        await seen("run", "lee", "You are lee.")
        run.cancel()
        with pytest.raises(asyncio.CancelledError):
            await run
    else:
        await run

    assert not active
    for seat in trial.seats:
        assert (
            index("sync-start", seat.name)
            < index("run", seat.name, seat.instruction)
            < index("sync-stop", seat.name)
        )
        download = (
            "compose",
            "cp",
            f"{seat.name}:/logs/agent/.",
            str(seat.paths.agent_dir),
        )
        assert index("sync-stop", seat.name) < index(*download)


async def test_regrade_refuses_seat_tasks(tmp_path: Path):
    config = _config(
        _task_dir(tmp_path),
        _participant("maya"),
        _participant("raj"),
        _participant("lee"),
        source_trial=SourceTrialConfig(action="regrade", type="local", path=tmp_path),
    )

    with pytest.raises(ValueError, match="Regrade does not support seat tasks"):
        await Trial.create(config)


@pytest.mark.parametrize(
    "participants, kwargs, extra, message",
    [
        (["maya", "raj"], {}, "", r"seats without a participant: \['lee'\]"),
        (
            ["maya", "raj", "lee", "zed"],
            {},
            "",
            r"participants for seats the task does not have: \['zed'\]",
        ),
        (
            ["maya", "raj", "lee"],
            {"agent": AgentConfig(name="claude-code")},
            "",
            "agent is set; a seat task takes participants",
        ),
        (
            ["maya", "raj", "lee"],
            {},
            "network_mode = 'no-network'",
            "restricted network_mode only on Sail",
        ),
        (
            ["maya", "raj", "lee"],
            {},
            "[verifier]\nenvironment_mode = 'separate'",
            r"must run in main \(shared mode\)",
        ),
    ],
)
async def test_launch_refusals_come_before_any_environment(
    tmp_path: Path, participants, kwargs, extra, message
):
    config = _config(
        _task_dir(tmp_path, extra=extra),
        *(_participant(seat) for seat in participants),
        **kwargs,
    )

    with pytest.raises(ValueError, match=message):
        await Trial.create(config)


async def test_launch_refusals_are_one_error(tmp_path: Path):
    config = _config(
        _task_dir(tmp_path), _participant("maya"), agent=AgentConfig(name="nop")
    )

    with pytest.raises(ValueError) as error:
        await Trial.create(config)

    assert str(error.value).count(";") == 2


async def test_play_ends_when_agents_under_test_end_and_the_rest_are_stopped(
    tmp_path: Path,
):
    trial = await _seats_trial(
        _config(
            _task_dir(tmp_path),
            _participant("maya"),
            _participant("raj", hold=True),
            _participant("lee", hold=True),
        )
    )

    run = asyncio.create_task(trial.run())
    await seen("ended", "maya")
    assert ("stopped", "lee") not in EVENTS
    RELEASE["raj"].set()
    result = await run

    assert result.exception_info is None
    assert index("ended", "raj") < index("stopped", "lee")
    for seat in trial.seats:
        download = ("compose", "cp", f"{seat.name}:/logs/agent/.")
        download += (str(seat.paths.agent_dir),)
        assert index("stopped", "lee") < index(*download) < index("verify")
    upload = next(e for e in EVENTS if e[-1] == "main:/logs/seats")
    assert upload[2] == f"{trial.paths.trial_dir / 'seats'}/."
    assert index(*upload) < index("verify") < index("stop")
    assert result.verifier_result is not None
    assert result.verifier_result.rewards == {"maya": 1}
    seats = _seat_results(result)
    assert seats["lee"].exception_info is None
    assert seats["maya"].agent_result.cost_usd == 0.5
    assert result.compute_token_cost_totals()[3] == 1.0


async def test_a_cancelled_trial_stays_cancelled_over_seat_errors(tmp_path: Path):
    trial = await _seats_trial(
        _config(
            _task_dir(tmp_path),
            _participant("maya", hold=True),
            _participant("raj"),
            _participant("lee", hold=True, fail="crash-on-cancel"),
        )
    )

    run = asyncio.create_task(trial.run())
    await seen("ended", "raj")
    run.cancel()
    with pytest.raises(asyncio.CancelledError):
        await run

    assert ("stopped", "lee") in EVENTS
    assert trial.result.exception_info is not None
    assert trial.result.exception_info.exception_type == "CancelledError"
    assert not _verified(trial)


async def test_every_seat_gets_its_own_instruction(tmp_path: Path):
    trial = await _seats_trial(
        _config(
            _task_dir(tmp_path),
            _participant("maya"),
            _participant("raj"),
            _participant("lee"),
            verifier=VerifierConfig(disable=True),
        )
    )

    await trial.run()

    runs = {e[1]: e[2] for e in EVENTS if e[0] == "run"}
    assert runs == {
        "maya": "You are maya.",
        "raj": "You are raj.",
        "lee": "You are lee.",
    }
    assert not any(e[-1] == "main:/logs/seats" for e in EVENTS)


async def test_seat_user_becomes_default_user_for_ownership_fixes(tmp_path: Path):
    trial = await _seats_trial(
        _config(
            _task_dir(tmp_path),
            _participant("maya"),
            _participant("raj"),
            _participant("lee"),
            verifier=VerifierConfig(disable=True),
        )
    )

    await trial.run()

    maya = trial.seats[0].environment
    assert maya.default_user == 1000
    id_command = next(e for e in EVENTS if e[-1].endswith("'id -u'") and "maya" in e)
    assert "-u" not in id_command
    work = next(e for e in EVENTS if "maya is working" in e[-1])
    assert _service_and_user(list(work[1:])) == ("maya", "")

    EVENTS.clear()
    codex = Codex(logs_dir=tmp_path / "codex", model_name="openai/gpt-5.5")
    await codex._upload_config_text(
        maya, content="{}", remote_path="/tmp/agent/config.json", filename="c.json"
    )

    execs = [e[1:] for e in EVENTS if e[:2] == ("compose", "exec")]
    fix = next(e for e in execs if "chown 1000 /tmp/agent/config.json" in e[-1])
    assert "chmod 600 /tmp/agent/config.json" in fix[-1]
    assert _service_and_user(list(fix)) == ("maya", "root")


async def test_agent_timeout_ends_everyone_still_running_and_still_grades(
    tmp_path: Path,
):
    trial = await _seats_trial(
        _config(
            _task_dir(tmp_path, timeout_sec=0.2),
            _participant("maya", hold=True),
            _participant("raj"),
            _participant("lee", hold=True),
        )
    )

    result = await trial.run()

    seats = _seat_results(result)
    assert ("stopped", "maya") in EVENTS and ("stopped", "lee") in EVENTS
    assert seats["raj"].exception_info is None
    assert seats["lee"].exception_info is None
    info = seats["maya"].exception_info
    assert info is not None and info.exception_type == "AgentTimeoutError"
    assert result.exception_info is not None
    assert result.exception_info.exception_type == "AgentTimeoutError"
    assert result.exception_info.exception_message.startswith("Seat 'maya': ")
    assert _verified(trial) and result.verifier_result is not None


@pytest.mark.parametrize(
    "fail, error, graded",
    [
        ("exit", "NonZeroAgentExitCodeError", True),
        ("auth", "AgentAuthenticationError", False),
    ],
)
async def test_an_agent_failure_reaches_the_trial_and_job_stats_and_grades_by_policy(
    tmp_path: Path, fail: str, error: str, graded: bool
):
    trial = await _seats_trial(
        _config(
            _task_dir(tmp_path),
            _participant("maya", fail=fail),
            _participant("raj"),
            _participant("lee", hold=True),
        )
    )

    result = await trial.run()

    seats = _seat_results(result)
    assert seats["maya"].exception_info.exception_type == error
    assert result.exception_info is not None
    assert result.exception_info.exception_type == error
    assert result.exception_info.exception_message.startswith("Seat 'maya': ")
    assert "Seat 'maya'" in trial.paths.exception_message_path.read_text()
    assert ("ended", "raj") in EVENTS and ("stopped", "lee") in EVENTS
    assert _verified(trial) is graded
    stats = JobStats()
    stats.increment(result)
    assert stats.n_errored_trials == 1
    assert any(error in s.exception_stats for s in stats.evals.values())


async def test_a_seat_crash_leaves_the_others_playing_and_grades_by_policy(
    tmp_path: Path,
):
    trial = await _seats_trial(
        _config(
            _task_dir(tmp_path),
            _participant("maya", hold=True),
            _participant("raj"),
            _participant("lee", fail="crash"),
        )
    )

    run = asyncio.create_task(trial.run())
    await seen("ended", "raj")
    assert ("stopped", "maya") not in EVENTS
    RELEASE["maya"].set()
    result = await run

    assert result.exception_info is not None
    assert result.exception_info.exception_type == "RuntimeError"
    assert result.exception_info.exception_message == "Seat 'lee': lee crashed"
    assert ("ended", "maya") in EVENTS
    assert _verified(trial)
    assert EVENTS[-1] == ("stop",)


async def test_override_error_policy_reaches_every_seat_error(tmp_path: Path):
    trial = await _seats_trial(
        _config(
            _task_dir(tmp_path),
            _participant("maya", fail="crash"),
            _participant("raj"),
            _participant("lee"),
            override_error_policy={"RuntimeError": {"should_grade": False}},
        )
    )

    result = await trial.run()

    maya = _seat_results(result)["maya"].exception_info
    assert maya is not None and maya.policy.should_grade is False
    assert result.exception_info is not None
    assert result.exception_info.policy.should_grade is False
    assert not _verified(trial)


async def test_all_seats_have_their_exec_processes_killed_before_collection(
    tmp_path: Path,
):
    trial = await _seats_trial(
        _config(
            _task_dir(tmp_path),
            _participant("maya"),
            _participant("raj"),
            _participant("lee", hold=True),
        )
    )

    result = await trial.run()

    assert result.exception_info is None
    kills = [e for e in EVENTS if e[:2] == ("compose", "exec") and "/proc/" in e[-1]]
    assert [_service_and_user(list(e[1:])) for e in kills] == [
        ("maya", "root"),
        ("raj", "root"),
        ("lee", "root"),
    ]
    for seat, kill in zip(trial.seats, kills, strict=True):
        download = (
            "compose",
            "cp",
            f"{seat.name}:/logs/agent/.",
            str(seat.paths.agent_dir),
        )
        assert index("stopped", "lee") < index(*kill) < index(*download)
        assert index(*download) < index("verify")


async def test_an_error_while_stopping_a_seat_does_not_fail_the_trial(
    tmp_path: Path,
):
    trial = await _seats_trial(
        _config(
            _task_dir(tmp_path),
            _participant("maya"),
            _participant("raj"),
            _participant("lee", hold=True, fail="crash-on-cancel"),
        )
    )

    result = await trial.run()

    assert ("stopped", "lee") in EVENTS
    assert result.exception_info is None
    assert _seat_results(result)["lee"].exception_info is None
    assert _verified(trial)


async def test_a_verifier_error_after_a_seat_error_is_the_trials_error(
    tmp_path: Path,
):
    trial = await _seats_trial(
        _config(
            _task_dir(tmp_path),
            _participant("maya", fail="exit"),
            _participant("raj"),
            _participant("lee"),
        )
    )
    trial._run_shared_verifier = AsyncMock(side_effect=RuntimeError("no reward"))

    result = await trial.run()

    assert result.exception_info is not None
    assert result.exception_info.exception_type == "RuntimeError"
    assert result.exception_info.exception_message == "no reward"
    maya = _seat_results(result)["maya"].exception_info
    assert maya is not None and maya.exception_type == "NonZeroAgentExitCodeError"
    assert [e.exception_type for e in result.recorded_exceptions()] == [
        "RuntimeError",
        "NonZeroAgentExitCodeError",
    ]


async def test_a_failed_log_download_warns_and_continues(
    tmp_path: Path, caplog: pytest.LogCaptureFixture
):
    trial = await _seats_trial(
        _config(
            _task_dir(tmp_path),
            _participant("maya"),
            _participant("raj"),
            _participant("lee"),
        )
    )
    raj = trial.seats[1]
    raj.environment.download_dir = AsyncMock(side_effect=RuntimeError("cp failed"))

    with caplog.at_level("ERROR"):
        result = await trial.run()

    assert result.exception_info is None
    assert f"Failed to download logs to {raj.paths.agent_dir}: cp failed" in (
        caplog.text
    )
    assert _verified(trial)


async def test_any_setup_failure_fails_the_trial_before_play(tmp_path: Path):
    trial = await _seats_trial(
        _config(
            _task_dir(tmp_path),
            _participant("maya"),
            {**_participant("raj", fail="setup"), "override_setup_timeout_sec": 0.05},
            _participant("lee"),
        )
    )

    result = await trial.run()

    assert result.exception_info is not None
    assert result.exception_info.exception_type == "AgentSetupTimeoutError"
    assert "raj" in result.exception_info.exception_message
    raj = _seat_results(result)["raj"].exception_info
    assert raj is not None and raj.exception_type == "AgentSetupTimeoutError"
    assert not any(e[0] == "run" for e in EVENTS)
    assert {e[1] for e in EVENTS if e[0] == "setup"} == {"maya", "raj", "lee"}


async def test_seats_are_set_up_once_compose_reports_them_ready(tmp_path: Path):
    trial = await _seats_trial(
        _config(
            _task_dir(tmp_path),
            _participant("maya"),
            _participant("raj"),
            _participant("lee"),
            verifier=VerifierConfig(disable=True),
        )
    )

    await trial.run()

    wait = next(e for e in EVENTS if e[:3] == ("compose", "up", "--detach"))
    assert wait[-3:] == ("maya", "raj", "lee") and "--wait" in wait
    assert all(index(*wait) < index("setup", seat) for seat in ("maya", "raj", "lee"))


async def test_install_only_sets_up_every_seat_and_plays_none(tmp_path: Path):
    trial = await _seats_trial(
        _config(
            _task_dir(tmp_path),
            _participant("maya"),
            _participant("raj"),
            _participant("lee"),
            install_only=True,
        )
    )

    await trial.run()

    assert {e[1] for e in EVENTS if e[0] == "setup"} == {"maya", "raj", "lee"}
    assert not any(e[0] == "run" for e in EVENTS)


SCRUBBED = {seat: f"{seat}-value-to-scrub" for seat in ("maya", "raj")}


async def test_secrets_of_every_seat_are_scrubbed_in_each_pass(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
):
    from harbor.trial import trial as trial_module

    original = trial_module.scrub_file_text
    calls: list[Path] = []

    def counting(path, text, secrets):
        calls.append(path)
        return original(path, text, secrets)

    monkeypatch.setattr(trial_module, "scrub_file_text", counting)
    trial = await _seats_trial(
        _config(
            _task_dir(tmp_path),
            {**_participant("maya"), "env": {"MAYA_API_KEY": SCRUBBED["maya"]}},
            {**_participant("raj"), "env": {"RAJ_API_KEY": SCRUBBED["raj"]}},
            _participant("lee"),
            verifier=VerifierConfig(disable=True),
        )
    )

    await trial.run()

    for seat, secret in SCRUBBED.items():
        log = trial.paths.trial_dir / "seats" / seat / "agent" / "log.txt"
        assert secret not in log.read_text()
        assert calls.count(log) == 2


async def test_every_seats_resolved_model_key_is_scrubbed(tmp_path: Path):
    trial = await _seats_trial(
        _config(
            _task_dir(tmp_path),
            _participant("maya"),
            _participant("raj"),
            _participant("lee"),
        )
    )
    for seat in trial.seats[:2]:
        agent = MagicMock(spec=BaseInstalledAgent)
        agent.extra_env = {}
        agent.mcp_servers = []
        agent.model_connection.api_key = f"{seat.name}-resolved-key"
        seat.agent = agent

    secrets = trial._secrets_to_scrub()

    assert {"maya-resolved-key", "raj-resolved-key"} <= secrets


async def test_trial_create_keeps_the_reserved_trial_id(tmp_path: Path):
    trial_id = uuid4()
    trial = await Trial.create(
        _config(
            _task_dir(tmp_path),
            _participant("maya"),
            _participant("raj"),
            _participant("lee"),
        ),
        trial_id=trial_id,
    )

    assert trial.id == trial_id


async def test_a_cancelled_trial_writes_the_usage_collected_so_far(tmp_path: Path):
    trial = await _seats_trial(
        _config(
            _task_dir(tmp_path),
            _participant("maya", hold=True),
            _participant("raj"),
            _participant("lee", hold=True),
        )
    )

    run = asyncio.create_task(trial.run())
    await seen("ended", "raj")
    run.cancel()
    with pytest.raises(asyncio.CancelledError):
        await run

    written = TrialResult.model_validate_json(trial.paths.result_path.read_text())
    assert written.exception_info is not None
    assert written.exception_info.exception_type == "CancelledError"
    assert _seat_results(written)["raj"].agent_result.cost_usd == 0.5
    assert written.compute_token_cost_totals()[3] == 0.5


async def test_lifecycle_events_are_journaled_in_the_trial_dir(tmp_path: Path):
    trial = await _seats_trial(
        _config(
            _task_dir(tmp_path),
            _participant("maya"),
            _participant("raj"),
            _participant("lee"),
        )
    )

    await trial.run()

    lines = (trial.paths.trial_dir / "trial-events.jsonl").read_text().splitlines()
    events = [json.loads(line)["event"] for line in lines]
    assert events == [
        "start",
        "environment-start",
        "agent-start",
        "agent-end",
        "verification-start",
        "end",
    ]


async def test_result_json_records_every_seat(tmp_path: Path):
    trial = await _seats_trial(
        _config(
            _task_dir(tmp_path),
            _participant("maya"),
            _participant("raj"),
            _participant("lee"),
            verifier=VerifierConfig(disable=True),
        )
    )

    await trial.run()

    data = json.loads(trial.paths.result_path.read_text())
    assert data["agent_info"]["name"] == "scripted"
    assert [(s["seat"], s["under_test"]) for s in data["seat_results"]] == [
        ("maya", True),
        ("raj", True),
        ("lee", False),
    ]
    for seat in data["seat_results"]:
        assert seat["agent_info"]["name"] == "scripted"
        assert seat["agent_setup"]["finished_at"] is not None
        assert seat["agent_execution"]["finished_at"] is not None
    config = json.loads(trial.paths.config_path.read_text())
    assert [p["seat"] for p in config["participants"]] == ["maya", "raj", "lee"]
    assert "agent" not in config
    reloaded = TrialResult.model_validate_json(trial.paths.result_path.read_text())
    assert [p.seat for p in reloaded.config.participants] == ["maya", "raj", "lee"]


async def test_each_seat_logs_under_its_own_name(tmp_path: Path):
    trial = await _seats_trial(
        _config(
            _task_dir(tmp_path),
            _participant("maya"),
            _participant("raj"),
            _participant("lee"),
            verifier=VerifierConfig(disable=True),
        )
    )
    await trial.run()

    for seat in trial.seats:
        assert seat.agent.logger.name.startswith(
            f"{trial.logger.name}.seats.{seat.name}."
        )
        assert seat.environment.logger.name.startswith(
            f"{trial.logger.name}.seats.{seat.name}."
        )


def test_trial_start_names_each_participant(tmp_path: Path, monkeypatch):
    from typer.testing import CliRunner

    from harbor.cli.main import app

    async def run(self):
        return TrialResult.model_construct(
            trial_name=self.config.trial_name,
            task_name="hello",
            started_at=None,
            finished_at=None,
            exception_info=None,
            verifier_result=None,
        )

    monkeypatch.setattr(SeatsTrial, "run", run)
    launch = _config(
        _task_dir(tmp_path),
        {**_participant("maya"), "model_name": "openai/gpt-6-luna"},
        _participant("raj"),
        _participant("lee"),
    )
    config_path = tmp_path / "launch.json"
    config_path.write_text(launch.model_dump_json())

    result = CliRunner().invoke(app, ["trial", "start", "--config", str(config_path)])

    assert result.exit_code == 0, result.output
    assert "Agent: oracle" not in result.output
    lines = result.output.splitlines()
    start = lines.index("Participants:")
    assert lines[start + 1 : start + 4] == [
        f"  maya: {AGENT} openai/gpt-6-luna (under test)",
        f"  raj: {AGENT} (under test)",
        f"  lee: {AGENT}",
    ]


def test_trial_start_preflights_every_participant(tmp_path: Path, monkeypatch):
    from typer.testing import CliRunner

    from harbor.agents.factory import AgentFactory
    from harbor.cli.main import app

    preflighted: list[AgentConfig] = []
    monkeypatch.setattr(
        AgentFactory,
        "run_preflight",
        classmethod(lambda cls, config, **_: preflighted.append(config)),
    )
    monkeypatch.setattr(SeatsTrial, "run", AsyncMock(side_effect=RuntimeError("ran")))
    launch = _config(
        _task_dir(tmp_path),
        _participant("maya"),
        _participant("raj"),
        _participant("lee"),
    )
    config_path = tmp_path / "launch.json"
    config_path.write_text(launch.model_dump_json())

    CliRunner().invoke(app, ["trial", "start", "--config", str(config_path)])

    assert [getattr(config, "seat", None) for config in preflighted] == [
        "maya",
        "raj",
        "lee",
    ]
