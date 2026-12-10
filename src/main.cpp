#include<iostream>
#include<simdjson.h>

int main() {
    simdjson::ondemand::parser parser;
    simdjson::padded_string json = R"({"price":96450})"_padded;
    simdjson::ondemand::document doc = parser.iterate(json);
    std::cout << "Hello World! Price: " << doc["price"].get_int64().value() << "\n";
    return 0;
}