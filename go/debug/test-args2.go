package main
import "fmt"
func main() {
	pub := "dvdrental_pub"
	pubList := "'" + pub + "'"
	str := fmt.Sprintf("publication_names '%s'", pubList)
	fmt.Println(str)
}
