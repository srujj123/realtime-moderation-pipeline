"""Synthetic content generator.

Used two ways: the producer streams simulated posts, and the classifier uses
it as a fallback training set when no real labeled dataset is supplied.
Templates are split into "train" and "holdout" groups so the reported
accuracy measures how well the model generalizes to phrasings it never saw,
not how well it memorized the generator.

The toxic examples are deliberately mild (insults and harassment, no slurs).
"""

from __future__ import annotations

import random

TOPICS = ["the new album", "my cat", "this recipe", "the game last night", "finals week", "my road trip",
          "this dance trend", "the sunset", "my first marathon", "the new phone", "this tutorial", "our team",
          "my dog", "the concert", "this outfit", "my garden", "the new episode", "this cafe", "my sister's wedding",
          "the beach", "this book", "my new job", "the farmers market", "this workout", "the snow day"]
POSITIVE = ["love", "can't stop thinking about", "really enjoyed", "highly recommend", "am obsessed with"]
INSULTS = ["idiot", "loser", "moron", "clown", "joke", "failure", "nobody", "waste of space"]
ADJ = ["pathetic", "worthless", "stupid", "disgusting", "useless", "dumb", "ugly"]

BENIGN = {
    "train": [
        "I {pos} {topic}!", "Does anyone else {pos} {topic}?", "Just finished {topic}, what a day",
        "Thoughts on {topic}? I {pos} it", "Shoutout to everyone who helped with {topic}",
        "Can't believe how good {topic} was", "Posting a quick update about {topic}",
    ],
    "holdout": [
        "Honestly {topic} made my week", "Who else is excited about {topic}?",
        "Tag a friend who would {pos} {topic}", "Not gonna lie, {topic} was kind of mid",
    ],
}
TOXIC = {
    "train": [
        "you are such a {adj} {insult}", "nobody wants you here, {insult}", "shut up you {adj} {insult}",
        "{insult}s like you should just log off forever", "go away, you're {adj} and everyone knows it",
        "lol what a {adj} {insult}, delete your account", "you're a {insult}, your {topic} post is {adj}",
    ],
    "holdout": [
        "imagine being this {adj}, total {insult}", "everyone laughs at you behind your back, {insult}",
        "your take on {topic} is {adj} just like you", "do us all a favor and disappear, {insult}",
    ],
}

# Optional endings make the simulated feed more varied, the way real posts are. Without them,
# thousands of users "independently" post identical sentences and the copy-paste rule fires.
SUFFIXES = ["", "", "", " #fyp", " #foryou", " #weekend", " #mood", " #tbt", " #viral", " lol", " haha",
            " !!", " 😂", " 🔥", " ❤️", " 🙌", " #nofilter", " fr", " ngl", " #blessed", " #grind", " 💯"]

SCAM = ["FREE CRYPTO giveaway!! DM me for giveaway now", "Guaranteed returns, double your money in 24h http://x.co/a",
        "fr33 crypt0 for the first 100 people"]
LINKS = ["check this out http://spam.example/{n} http://spam.example/{m} http://spam.example/{k}"]


def _fill(tpl: str, rng: random.Random) -> str:
    # Fill every {placeholder} in a template with a random choice. str.format ignores unused keys.
    return tpl.format(topic=rng.choice(TOPICS), pos=rng.choice(POSITIVE), insult=rng.choice(INSULTS),
                      adj=rng.choice(ADJ), n=rng.randint(1, 999), m=rng.randint(1, 999), k=rng.randint(1, 999))


def labeled(n: int, split: str = "train", toxic_ratio: float = 0.4, seed: int = 0) -> tuple[list[str], list[int]]:
    """Return (texts, labels) where label 1 = toxic."""
    rng = random.Random(seed)  # seeded so training data is identical on every build
    texts, labels = [], []
    for _ in range(n):
        is_toxic = rng.random() < toxic_ratio
        tpl = rng.choice((TOXIC if is_toxic else BENIGN)[split])
        texts.append(_fill(tpl, rng) + rng.choice(SUFFIXES))
        labels.append(int(is_toxic))
    return texts, labels


def random_post_text(rng: random.Random) -> str:
    """One post body for the live simulator, mixing all content types."""
    r = rng.random()
    # Traffic mix: ~70% normal, ~18% toxic, ~7% scam, ~5% link spam.
    if r < 0.70:
        return _fill(rng.choice(BENIGN["train"] + BENIGN["holdout"]), rng) + rng.choice(SUFFIXES)
    if r < 0.88:
        return _fill(rng.choice(TOXIC["train"] + TOXIC["holdout"]), rng) + rng.choice(SUFFIXES)
    if r < 0.95:
        return rng.choice(SCAM)
    return _fill(rng.choice(LINKS), rng)
