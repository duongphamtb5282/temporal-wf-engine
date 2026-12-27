from django.core.management.base import BaseCommand, CommandError

from flow_integrations.registry import get_action

from ...authoring.usage import find_action_usage


class Command(BaseCommand):
    help = "List the active flow versions and the open runs that need an action."

    def add_arguments(self, parser):
        parser.add_argument("name", help="The name of the action, such as pricing.quote")

    def handle(self, *args, **options):
        name = options["name"]
        readable = unreadable = 0
        for used in find_action_usage(name):
            state = "active" if used.active else "archived"
            line = (
                f"{used.version.flow} version {used.version.number}: {state}, "
                f"{used.open_runs} open run(s)"
            )
            if used.actions is None:
                unreadable += 1
                line += ", definition cannot be read"
            else:
                readable += 1
            self.stdout.write(line)
        # After the list: an action that was removed too early is unknown, and still needed.
        errors = []
        if get_action(name) is None:
            errors.append(f"Action not registered: {name}")
        if unreadable:
            errors.append(f"{unreadable} definition(s) cannot be read, so they may need {name}.")
        if errors:
            raise CommandError("\n".join(errors))
        if not readable:
            self.stdout.write(f"{name} is not used.")
