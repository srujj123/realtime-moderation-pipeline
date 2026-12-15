from modpipe.producer import CAMPAIGN_TEXT, TrafficSimulator


def test_simulator_mix_is_reproducible_and_varied():
    a = [TrafficSimulator(seed=3).next_post().text for _ in range(1)]
    b = [TrafficSimulator(seed=3).next_post().text for _ in range(1)]
    assert a == b
    sim = TrafficSimulator(seed=1)
    posts = [sim.next_post() for _ in range(3000)]
    assert any(p.user_id.startswith("bot") for p in posts)
    assert sum(p.text == CAMPAIGN_TEXT for p in posts) > 10
    assert len({p.event_id for p in posts}) == 3000
