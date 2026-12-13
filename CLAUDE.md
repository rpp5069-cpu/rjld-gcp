# Git identity and commit rules

Before doing anything else in this repo, check my git identity and commit settings:

1. Run `env | grep GIT_` and confirm GIT_AUTHOR_NAME, GIT_AUTHOR_EMAIL,
   GIT_COMMITTER_NAME and GIT_COMMITTER_EMAIL are set to Rickey Patel / rpp5069@gmail.com.
   If any are missing or wrong, tell me before making any commits.
2. If .claude/settings.json is missing the attribution block below, add it, merged with any existing keys:
   {"attribution": {"commit": "", "pr": "", "sessionUrl": false}}
   Make that change as one commit. If the block is already there, skip this step and make no commit.
3. After every commit, run `git log -1 --format='%an <%ae> | %cn <%ce>%n%B'` and show me the output.
   The author and committer must both be me, and the message must have no Co-Authored-By
   or Claude-Session lines.
4. Don't rewrite or force-push existing history unless I ask.

Always commit only as Rickey Patel <rpp5069@gmail.com>, with no Co-Authored-By,
Claude-Session or other Claude attribution lines in commit messages or pull request descriptions.
