/* Standalone test peer using the reference library; never linked into Go. */
#include <uipc/uipc.h>
#include <uipc/upack.h>
#include <stdio.h>
#include <string.h>
#include <unistd.h>

#define CHECK(expr) do { if (!(expr)) { fprintf(stderr, "interop failed: %s\n", #expr); return 1; } } while (0)

static Packet *sample(void) {
    PacketObject *root = packet_object_new_compound();
    PacketObject *array = packet_object_new_array(0);
    packet_array_insert(array, packet_object_new_integer(-1));
    packet_array_insert(array, packet_object_new_integer(-2147483647 - 1));
    packet_array_insert(array, packet_object_new_string(""));
    packet_array_insert(array, packet_object_new_string("hello"));
    packet_array_insert(array, packet_object_new_array(0));
    packet_compound_insert(root, "values", array);
    packet_compound_insert(root, "empty", packet_object_new_compound());
    return packet_new(root);
}

static void release_connection(Connection *c) {
    connection_close(c);
    uipc_free(c);
}

int main(int argc, char **argv) {
    CHECK(argc >= 2);
    if (!strcmp(argv[1], "emit")) {
        Packet *packet = sample();
        PacketBuffer bytes = packet_serialize(packet);
        size_t size = packet_buffer_size(bytes);
        CHECK(fwrite(bytes, 1, size, stdout) == size);
        packet_buffer_free(bytes);
        packet_free(packet);
    } else if (!strcmp(argv[1], "roundtrip")) {
        unsigned char input[65536];
        size_t size = fread(input, 1, sizeof(input), stdin);
        CHECK(!ferror(stdin) && size > 0 && size < sizeof(input));
        PacketBuffer bytes = packet_buffer_from_data(input, size);
        Packet *packet = packet_deserialize(bytes);
        CHECK(packet);
        PacketBuffer encoded = packet_serialize(packet);
        size = packet_buffer_size(encoded);
        CHECK(fwrite(encoded, 1, size, stdout) == size);
        packet_buffer_free(encoded);
        packet_buffer_free(bytes);
        packet_free(packet);
    } else if (!strcmp(argv[1], "client")) {
        CHECK(argc == 3);
        Connection *conn = connection_allocate(argv[2]);
        CHECK(conn && connection_connect(conn));
        Packet *packet = sample();
        PacketBuffer bytes = packet_serialize(packet);
        Message *request = request_new(bytes, packet_buffer_size(bytes));
        CHECK(request && connection_send_message(conn, request) >= 0);
        Message *response = connection_recv_message(conn);
        CHECK(response && response->type == MSG_RESPONSE && response->version == request->version);
        CHECK(response->request_id == request->request_id && response->length == request->length);
        CHECK(!memcmp(response->payload, request->payload, request->length - 6));
        uipc_free(response);
        uipc_free(request);
        packet_buffer_free(bytes);
        packet_free(packet);
        release_connection(conn);
    } else if (!strcmp(argv[1], "server")) {
        CHECK(argc == 3);
        int fd = socket(AF_UNIX, SOCK_STREAM, 0);
        CHECK(fd >= 0);
        struct sockaddr_un addr = {0};
        addr.sun_family = AF_UNIX;
        CHECK(strlen(argv[2]) < sizeof(addr.sun_path));
        strcpy(addr.sun_path, argv[2]);
        CHECK(bind(fd, (struct sockaddr *)&addr, sizeof(addr)) == 0);
        CHECK(listen(fd, 1) == 0);
        CHECK(puts("ready") >= 0 && fflush(stdout) == 0);
        int client = accept(fd, NULL, NULL);
        CHECK(client >= 0);
        Connection *conn = connection_from_socket(client, argv[2]);
        CHECK(conn);
        Message *request = connection_recv_message(conn);
        CHECK(request && request->type == MSG_REQUEST);
        Packet *packet = packet_from_message(request);
        CHECK(packet);
        PacketBuffer bytes = packet_serialize(packet);
        Message *response = response_new(request, bytes, packet_buffer_size(bytes));
        CHECK(response && connection_send_message(conn, response) >= 0);
        uipc_free(response);
        uipc_free(request);
        packet_buffer_free(bytes);
        packet_free(packet);
        release_connection(conn);
        close(fd);
        unlink(argv[2]);
    } else CHECK(0);
    return 0;
}
