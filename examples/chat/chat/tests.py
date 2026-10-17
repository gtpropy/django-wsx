from django.contrib.auth import get_user_model
from rest_framework.test import APIClient, APITestCase

from .models import Message, Room
from .rules import clean_text, visible_rooms

User = get_user_model()


class RulesTests(APITestCase):
    def test_clean_text(self):
        self.assertEqual(clean_text("  hi  "), "hi")
        for bad in ("", "   ", "x" * 2001):
            with self.assertRaises(ValueError):
                clean_text(bad)

    def test_private_rooms_are_visible_to_members_and_owner_only(self):
        a, b, c = (User.objects.create_user(n) for n in "abc")
        pub = Room.objects.create(name="pub", owner=a)
        priv = Room.objects.create(name="priv", owner=a, private=True)
        priv.members.add(b)
        seen = lambda u: set(Room.objects.filter(visible_rooms(u)))  # noqa: E731
        self.assertEqual(seen(a), {pub, priv})
        self.assertEqual(seen(b), {pub, priv})
        self.assertEqual(seen(c), {pub})


class ApiTests(APITestCase):
    def setUp(self):
        self.alice = User.objects.create_user("alice", password="correct horse 42")
        self.client = APIClient()
        self.client.force_authenticate(self.alice)

    def test_login_is_required(self):
        self.assertEqual(APIClient().get("/api/rooms/").status_code, 403)

    def test_create_room_post_message_and_read_history(self):
        r = self.client.post("/api/rooms/", {"name": "lobby"}, format="json")
        self.assertEqual(r.status_code, 201)
        self.assertEqual((r.data["owner"], r.data["member_count"]), ("alice", 1))
        url = f"/api/rooms/{r.data['id']}/messages/"
        self.assertEqual(self.client.post(url, {"text": " hi "}, format="json").status_code, 201)
        self.assertEqual(self.client.post(url, {"text": "  "}, format="json").status_code, 400)
        self.assertEqual([m["text"] for m in self.client.get(url).data["results"]], ["hi"])
        self.assertEqual(Message.objects.get().author, self.alice)

    def test_strangers_cannot_see_or_post_to_private_rooms(self):
        room = Room.objects.create(name="secret", owner=self.alice, private=True)
        bob = APIClient()
        bob.force_authenticate(User.objects.create_user("bob"))
        self.assertEqual(bob.get(f"/api/rooms/{room.pk}/").status_code, 404)
        self.assertEqual(bob.post(f"/api/rooms/{room.pk}/messages/", {"text": "x"}, format="json").status_code, 404)
