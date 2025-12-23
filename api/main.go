package main

import (
	"database/sql"
	"net/http"

	_ "github.com/denisenkom/go-mssqldb"
	"github.com/gin-gonic/gin"
)

func main() {
	db, err := sql.Open(
		"sqlserver",
		"sqlserver://sa:Password@123@mssql:1433?database=appdb&encrypt=disable",
	)
	if err != nil {
		panic(err)
	}

	if err := db.Ping(); err != nil {
		panic(err)
	}
	r := gin.Default()

	// GET /users/{id} → user + last 5 orders
	r.GET("/users/:id", func(c *gin.Context) {
		id := c.Param("id")

		rows, err := db.Query(
			`SELECT TOP 5 OrderId, Amount
		 FROM Orders
		 WHERE UserId = @p1
		 ORDER BY OrderId DESC`, // temporary order
			id,
		)
		if err != nil {
			c.JSON(http.StatusInternalServerError, gin.H{
				"error": err.Error(),
			})
			return
		}
		defer rows.Close()

		var orders []gin.H
		for rows.Next() {
			var oid string
			var amt float64
			if err := rows.Scan(&oid, &amt); err != nil {
				c.JSON(http.StatusInternalServerError, gin.H{
					"error": err.Error(),
				})
				return
			}
			orders = append(orders, gin.H{
				"orderId": oid,
				"amount":  amt,
			})
		}

		c.JSON(http.StatusOK, gin.H{
			"userId": id,
			"orders": orders,
		})
	})

	// GET /orders/{id} → order + payment status
	r.GET("/orders/:id", func(c *gin.Context) {
		id := c.Param("id")

		var status string
		err := db.QueryRow(
			"SELECT Status FROM Payments WHERE OrderId = @p1",
			id,
		).Scan(&status)

		if err == sql.ErrNoRows {
			c.JSON(http.StatusNotFound, gin.H{
				"error": "order not found",
			})
			return
		}
		if err != nil {
			c.JSON(http.StatusInternalServerError, gin.H{
				"error": err.Error(),
			})
			return
		}

		c.JSON(http.StatusOK, gin.H{
			"orderId":       id,
			"paymentStatus": status,
		})
	})

	r.Run(":8080")
}
