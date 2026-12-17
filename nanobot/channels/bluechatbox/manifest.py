"""BlueChatBox channel descriptor (no runtime imports)."""

from nanobot.channels._manifest import field
from nanobot.channels.contracts import ChannelSetupSpec
from nanobot.channels.plugin import ChannelPlugin

SETUP_SPEC = ChannelSetupSpec(
    fields={
        "stateDir": field(),
        "streaming": field("bool", default=True),
        "sendProgress": field("bool", default=True),
        "sendToolHints": field("bool", default=True),
    },
    official_url="https://bluechatbox.com",
)

PLUGIN = ChannelPlugin(
    name="bluechatbox",
    display_name="BlueChatBox",
    runtime=f"{__package__}.runtime:BlueChatBoxChannel",
    setup=SETUP_SPEC,
    # Installed with this package (pip install nanobot-bluechatbox), so nothing more to fetch here.
    dependencies=(),
)
