from django.apps import AppConfig


class ChatConfig(AppConfig):
    name = "chat"

    def ready(self) -> None:
        # Writes made through DRF (or the admin, or a shell) are not wsx actions, so forward them to the
        # gateway: every browser watching the room sees them live. Installed on the first request because
        # building the wsx app needs Django fully set up.
        from django.core.signals import request_started

        def install(**_: object) -> None:
            request_started.disconnect(dispatch_uid="chat-live-signals")
            import wsx.contrib.django as wsxd

            wsxd.install_live_signals()

        request_started.connect(install, weak=False, dispatch_uid="chat-live-signals")
