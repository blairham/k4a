# Renders the README screenshots into docs/images. Run through
# `make screenshots`, which starts the seeded fake cluster (hack/demo) and
# sets K4A_DEMO_HOME to a throwaway HOME holding its `demo` context.
#
# k4a starts under env -i with that HOME and an explicit --config, so no
# real context, index endpoint, schema registry, AWS profile or KAFKA_*/K4A_*
# variable from the shell running this can reach it: the only cluster it can
# see is the fake one.

Set Shell "bash"
Set FontSize 14
Set Width 1640
Set Height 900
Set Padding 16
Set TypingSpeed 0
Set Theme "Builtin Dark"

Hide
Type `clear && env -i PATH="$PATH" TERM="$TERM" LANG="$LANG" HOME="$K4A_DEMO_HOME" ./dist/k4a --config "$K4A_DEMO_HOME/.k4a/config.yaml" --context demo`
Enter
Sleep 4s
Show

# Topics, with message counts.
Sleep 2s
Screenshot docs/images/topics.png
Sleep 500ms

# orders: partitions, offsets and retention.
Type "/orders"
Enter
Sleep 500ms
Type "o"
Sleep 2s
Screenshot docs/images/topic-detail.png
Sleep 500ms
Escape
Sleep 500ms

# The live tail, then one message.
Enter
Sleep 4s
Screenshot docs/images/messages.png
Sleep 500ms
Enter
Sleep 1s
Screenshot docs/images/message-detail.png
Sleep 500ms
Escape
Sleep 500ms
Escape
Sleep 500ms
Escape
Sleep 500ms

# Consumer groups and billing's lag.
Type "2"
Sleep 3s
Screenshot docs/images/groups.png
Sleep 500ms
Type "/billing"
Enter
Sleep 500ms
Enter
Sleep 2s
Screenshot docs/images/group-detail.png
Sleep 500ms
Escape
Sleep 500ms
Escape
Sleep 500ms

# Brokers and ACLs.
Type "3"
Sleep 2s
Screenshot docs/images/cluster.png
Sleep 500ms
Type "4"
Sleep 2s
Screenshot docs/images/acls.png
Sleep 500ms

# Help for the Topics view.
Type "1"
Sleep 1s
Type "?"
Sleep 1s
Screenshot docs/images/help.png
Sleep 500ms

Hide
Escape
Type ":q"
Enter
