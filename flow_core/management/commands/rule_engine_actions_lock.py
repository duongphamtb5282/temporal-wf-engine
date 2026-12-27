from pathlib import Path

from django.core.management.base import BaseCommand, CommandError

from ...authoring import actions_lock


class Command(BaseCommand):
    help = "Write actions.lock, the reviewed state of all registered actions, or check it in CI."

    def add_arguments(self, parser):
        parser.add_argument(
            "path",
            nargs="?",
            type=Path,
            default=Path("actions.lock"),
            help="The file to write or check. Default: actions.lock in the current folder",
        )
        parser.add_argument(
            "--check", action="store_true", help="Change nothing, and fail if the file is outdated"
        )

    def handle(self, *args, **options):
        path = Path(options["path"])
        locked = self._read(path)
        try:
            current = actions_lock.registered_actions()
        except actions_lock.ActionsLockError as exc:
            raise CommandError(str(exc)) from exc
        if options["check"]:
            self._check(path, locked, current)
        else:
            self._write(path, locked or {}, current)

    def _read(self, path: Path) -> actions_lock.Lock | None:
        try:
            return actions_lock.parse(path.read_text(encoding="utf-8"))
        except FileNotFoundError:
            return None
        except actions_lock.ActionsLockError as exc:
            raise CommandError(f"{path} is {exc}. Restore it from git.") from exc
        except (OSError, UnicodeDecodeError) as exc:
            raise CommandError(f"{path} cannot be read: {exc}") from exc

    def _check(
        self, path: Path, locked: actions_lock.Lock | None, current: actions_lock.Lock
    ) -> None:
        update = f"manage.py rule_engine_actions_lock {path}"
        if locked is None:
            raise CommandError(f"{path} does not exist. Create it with: {update}")
        if messages := actions_lock.differences(locked, current):
            raise CommandError(
                "\n".join(
                    [
                        f"{path} does not match the registered actions:",
                        *[f"- {message}" for message in messages],
                        f"To update the file, run: {update}",
                    ]
                )
            )
        self.stdout.write(f"{path} matches the {len(current)} registered action(s).")

    def _write(self, path: Path, locked: actions_lock.Lock, current: actions_lock.Lock) -> None:
        if messages := actions_lock.changed_models(locked, current):
            raise CommandError(
                "\n".join(
                    [
                        f"{path} was not changed:",
                        *[f"- {message}" for message in messages],
                        "If no published version ever used such an action, "
                        "remove its entry from the file first.",
                    ]
                )
            )
        for name in actions_lock.removed_actions(locked, current):
            self.stdout.write(
                f"Removed {name}. Check that nothing needs it: {actions_lock.usage_command(name)}"
            )
        try:
            path.write_text(actions_lock.render(current), encoding="utf-8", newline="\n")
        except OSError as exc:
            raise CommandError(f"{path} cannot be written: {exc}") from exc
        self.stdout.write(f"Wrote {len(current)} action(s) to {path}.")
