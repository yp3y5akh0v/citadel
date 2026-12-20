mem.remember("project", {
    "kind": "fact",
    "text": "Backups on NAS-2"
})
hits = mem.recall(
    "project",
    text="Where are backups?",
    k=1,
)
for hit in hits:
    print(hit.text)
