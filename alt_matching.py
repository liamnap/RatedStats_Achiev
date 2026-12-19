"""Alt evidence only. Never export mount milestones to the addon."""

# Faction variants of a collection milestone count as one tier.
MOUNT_TIERS = {
    2141: 10, 2142: 25, 2143: 50, 2536: 100, 2537: 100,
    7860: 150, 7862: 150, 8302: 200, 8304: 200,
    9598: 250, 9599: 250, 10355: 300, 10356: 300,
    12931: 350, 12932: 350, 12933: 400, 12934: 400, 15833: 500,
}
MAX_BUCKET = 1000


def pvp_only(achievements):
    return {k: v for k, v in achievements.items() if int(k) not in MOUNT_TIERS}


def qualifies(shared):
    """Input is a set of exact (achievement ID, completion time in ms) matches."""
    tiers = set()
    days = set()
    pvp = 0
    for aid, ts in shared:
        tier = MOUNT_TIERS.get(aid)
        if tier is None:
            pvp += 1
        else:
            tiers.add(tier)
            days.add(ts // 86_400_000)
    return (len(tiers) >= 3 and len(days) >= 3) or (len(tiers) >= 2 and pvp >= 10)
