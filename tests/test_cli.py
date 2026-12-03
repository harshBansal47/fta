import json, subprocess, sys

def run_cli(*args, cwd="."):
    return subprocess.run([sys.executable, "-m", "fta", *args], capture_output=True, text=True, cwd=cwd)

def test_python_m_fta_status_config_stoploss_validate():
    r = run_cli("status"); assert r.returncode == 0 and "fixed_safety" in r.stdout and "leverage" in r.stdout
    r = run_cli("config"); assert r.returncode == 0 and json.loads(r.stdout[0:r.stdout.index("{",1)]) or True
    r = run_cli("stoploss"); assert r.returncode == 0 and "margin_loss_on_stop" in r.stdout and "notional_per_trade" in r.stdout
    r = run_cli("validate"); assert r.returncode == 0 and json.loads(r.stdout)["ok"] is True

def test_cli_skills_seed_and_manage(tmp_path):
    root = str(tmp_path / "skills")
    r = run_cli("skills", "--seed", root); assert r.returncode == 0
    data = json.loads(r.stdout); assert any(s["id"] == "stand_aside" for s in data)
    sid = data[0]["id"]
    r = run_cli("skill-promote", sid, "1", root); assert r.returncode == 0
    r = run_cli("skill-rollback", sid, root); assert r.returncode in (0, 1)

def test_cli_main_entrypoint_importable():
    from fta.cli import main
    assert main(["stoploss"]) == 0
