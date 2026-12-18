"""The weekly builds push the site's files before they move a rolling release.

A push rejected because main moved on (another workflow pushed first) used to
leave a new release beside last week's site files: the network or timetable
had moved, the stop lists and figures that describe it had not."""
from pathlib import Path

WORKFLOWS = Path(__file__).resolve().parent.parent / ".github" / "workflows"


def _steps(name):
    text = (WORKFLOWS / name).read_text()
    return text, [line.strip()[len("- name: "):] for line in text.splitlines() if line.strip().startswith("- name: ")]


def test_the_network_is_checked_then_the_files_pushed_then_the_release_moved():
    text, steps = _steps("sussex-network.yml")
    assert steps.index("Check the network archive") == steps.index("Build the Sussex network") + 1
    assert steps.index("Commit the stop lists and ward figures") < steps.index("Publish the network")
    assert "git pull --rebase origin main" in text


def test_the_timetable_files_are_pushed_before_the_rolling_release_moves():
    text, steps = _steps("update-timetable.yml")
    assert steps.index("Commit refreshed statistics and stop list") < steps.index("Move the rolling release to it")
    assert "git pull --rebase origin main" in text


def test_the_worker_is_deployed_only_from_the_newest_main():
    """A manual run on another branch, or a re-run of an old main run, used to
    deploy whatever it had checked out to the live Worker."""
    text, steps = _steps("deploy-worker.yml")
    assert steps.index("Check this is the newest main") < steps.index("Deploy")
    assert "git ls-remote origin refs/heads/main" in text
    deploy = text.split("- name: Deploy")[1]
    assert "steps.ref.outputs.ok == 'true'" in deploy, "the deploy waits on the check"


def test_the_manual_object_floor_is_checked_before_anything_is_downloaded():
    """The floor was pasted into the shell: "900x" made both comparisons error
    inside the test, so a partial day passed the floor it was meant to meet."""
    text, _ = _steps("process-snapshots.yml")
    fetch = text.split("- name: Fetch the day's snapshots")[1].split("- name: ")[0]
    assert "${{ inputs.min_objects_per_feed }}" not in fetch.split("run: |")[1], "never pasted into the script"
    assert "MIN_OBJECTS: ${{ inputs.min_objects_per_feed }}" in fetch
    run = fetch.split("run: |")[1]
    assert run.index("=~ ^[0-9]") < run.index("mkdir -p"), "validated before downloading"


def test_the_expiry_watch_reads_the_timetable_being_served_not_an_archive():
    """When the live timetable didn't cover yesterday, the night's run fetched
    an archived build into the same file, and the watch then raised or cleared
    its issues on that archive."""
    text, _ = _steps("process-snapshots.yml")
    step = text.split("- name: Check every operator's journeys are in our timetable")[1].split("- name: ")[0]
    assert '"$TIMETABLE_TAG" = "timetable-latest"' in step
    assert "gh release download timetable-latest -p timetable.sqlite -O served-timetable.sqlite" in step
    assert "GH_TOKEN" in step


def test_the_network_is_built_from_the_timetable_runs_own_feed():
    """BODS could replace its archive between the two runs, so the network was
    built from a different feed than the timetable it follows."""
    timetable, _ = _steps("update-timetable.yml")
    assert "BODS_GTFS_KEEP: build/regional/south_east.gtfs.zip" in timetable
    assert "name: bods-south-east-gtfs" in timetable
    network, steps = _steps("sussex-network.yml")
    assert steps.index("Fetch the timetable run's BODS feed") < steps.index("Build the Sussex network")
    assert "run-id: ${{ github.event.workflow_run.id }}" in network
    assert "--gtfs build/regional/south_east.gtfs.zip" in network
